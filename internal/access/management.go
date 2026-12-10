package access

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type change struct {
	role               Role
	expectedAssignment *AssignmentState
	admin              *bool
	credential         CredentialSpec
}

func (s *Store) CreatePrincipal(ctx context.Context, bearer, requestID string, p identity.Principal) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpCreatePrincipal, Target{Principal: p}}, change{})
}

func (s *Store) DisablePrincipal(ctx context.Context, bearer, requestID string, p identity.Principal) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpDisablePrincipal, Target{Principal: p}}, change{})
}

func (s *Store) CreateNamespace(ctx context.Context, bearer, requestID, namespace string) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpCreateNamespace, Target{Namespace: namespace}}, change{})
}

// SetAssignment unconditionally inserts or replaces one assignment.
func (s *Store) SetAssignment(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string, role Role) (Receipt, error) {
	return s.setAssignment(ctx, bearer, requestID, p, namespace, role, nil)
}

func (s *Store) SetAssignmentIfCurrent(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string, role Role, expected AssignmentState) (Receipt, error) {
	return s.setAssignment(ctx, bearer, requestID, p, namespace, role, &expected)
}

func (s *Store) setAssignment(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string, role Role, expected *AssignmentState) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpSetAssignment, Target{Principal: p, Namespace: namespace}}, change{role: role, expectedAssignment: expected})
}

func (s *Store) RemoveAssignment(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpRemoveAssignment, Target{Principal: p, Namespace: namespace}}, change{})
}

func (s *Store) SetAdmin(ctx context.Context, bearer, requestID string, p identity.Principal, admin *bool) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpSetAdmin, Target{Principal: p}}, change{admin: admin})
}

// IssueCredential decodes the credential specification only after authorizing
// the caller under the write lock. Decode must not perform I/O.
func (s *Store) IssueCredential(ctx context.Context, bearer, requestID string, p identity.Principal, decode func() (CredentialSpec, error)) (Issuance, error) {
	key := ReceiptKey{requestID, OpIssueCredential, Target{Principal: p}}
	return s.mutate(ctx, bearer, key, func() (change, error) {
		spec, err := decode()
		return change{credential: spec}, err
	})
}

func (s *Store) RevokeCredential(ctx context.Context, bearer, requestID string, p identity.Principal, credentialID string) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpRevokeCredential, Target{Principal: p, CredentialID: credentialID}}, change{})
}

func (s *Store) writeReceipt(ctx context.Context, bearer string, key ReceiptKey, c change) (Receipt, error) {
	out, err := s.mutate(ctx, bearer, key, func() (change, error) { return c, nil })
	return out.Receipt, err
}

func (s *Store) mutate(ctx context.Context, bearer string, key ReceiptKey, decode func() (change, error)) (Issuance, error) {
	digest, ok := bearerDigest(bearer)
	if !ok {
		return Issuance{}, ErrUnauthenticated
	}
	// The SQLite pool uses immediate writes. Authentication, request-ID
	// deduplication, mutation, and the last-admin check share this write gate.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Issuance{}, err
	}
	defer func() { _ = tx.Rollback() }()
	caller, err := s.authenticate(ctx, tx, digest)
	if err != nil {
		return Issuance{}, err
	}
	if !caller.AccessAdmin {
		return Issuance{}, ErrPermissionDenied
	}
	c, err := decode()
	if err != nil {
		return Issuance{}, err
	}
	if !key.valid() || !c.valid(key.Operation) {
		return Issuance{}, ErrInvalidArgument
	}

	original, err := findAudit(ctx, tx, key.RequestID)
	switch {
	case err == nil:
		if original.Key != key || original.Actor != caller.Principal || !c.matches(original) {
			return Issuance{}, ErrConflict
		}
		return Issuance{Receipt: Receipt{AuthorityID: s.id, Event: original}}, nil
	case !errors.Is(err, sql.ErrNoRows):
		return Issuance{}, err
	}

	at := s.now().UTC()
	result, issued, err := applyChange(ctx, tx, key, c, at)
	if err != nil {
		return Issuance{}, err
	}
	if key.Operation == OpDisablePrincipal || key.Operation == OpRevokeCredential || (key.Operation == OpSetAdmin && !*c.admin) {
		if err := requireLastAdmin(ctx, tx); err != nil {
			return Issuance{}, err
		}
	}
	event := AuditEvent{
		Key: key, Actor: caller.Principal, ActorCredentialID: caller.CredentialID, At: at, Result: result,
		expectedAssignment: c.expectedAssignment,
	}
	if err := insertAudit(ctx, tx, &event); err != nil {
		return Issuance{}, err
	}
	if err := tx.Commit(); err != nil {
		return Issuance{}, err
	}
	return Issuance{Receipt: Receipt{AuthorityID: s.id, Event: event}, Bearer: issued}, nil
}

func (c change) valid(op Operation) bool {
	switch op {
	case OpSetAssignment:
		return (c.role == Member || c.role == Operator) && (c.expectedAssignment == nil || c.expectedAssignment.valid())
	case OpSetAdmin:
		return c.admin != nil
	case OpIssueCredential:
		return validText(c.credential.Label, 128) && validExpiry(c.credential.ExpiresAt)
	default:
		return true
	}
}

func (c change) matches(event AuditEvent) bool {
	switch event.Key.Operation {
	case OpSetAssignment:
		a, b := c.expectedAssignment, event.expectedAssignment
		return event.Result.Role == c.role && (a == b || (a != nil && b != nil && *a == *b))
	case OpSetAdmin:
		return event.Result.AccessAdmin == *c.admin
	case OpIssueCredential:
		spec := event.Result.Credential
		return spec != nil && spec.Label == c.credential.Label && spec.ExpiresAt.Equal(c.credential.ExpiresAt)
	default:
		return true
	}
}

func applyChange(ctx context.Context, tx *sql.Tx, key ReceiptKey, c change, at time.Time) (Result, string, error) {
	p, namespace := key.Target.Principal, key.Target.Namespace
	var result Result
	var err error
	switch key.Operation {
	case OpCreatePrincipal:
		err = affect(ctx, tx, ErrConflict, `INSERT INTO access_principals (kind, subject_id) VALUES (?, ?) ON CONFLICT DO NOTHING`, p.Kind, p.SubjectID)
	case OpDisablePrincipal:
		err = affect(ctx, tx, ErrNotFound, `UPDATE access_principals SET enabled = 0 WHERE kind = ? AND subject_id = ?`, p.Kind, p.SubjectID)
	case OpCreateNamespace:
		err = affect(ctx, tx, ErrConflict, `INSERT INTO access_namespaces (name) VALUES (?) ON CONFLICT DO NOTHING`, namespace)
	case OpSetAssignment:
		previous := AssignmentUnassigned
		err = tx.QueryRowContext(ctx, `SELECT role FROM access_assignments WHERE namespace = ? AND kind = ? AND subject_id = ?`,
			namespace, p.Kind, p.SubjectID).Scan(&previous)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return Result{}, "", err
		}
		if c.expectedAssignment != nil && previous != *c.expectedAssignment {
			return Result{}, "", ErrAssignmentChanged
		}
		err = affect(ctx, tx, ErrNotFound, `INSERT INTO access_assignments (namespace, kind, subject_id, role)
SELECT n.name, p.kind, p.subject_id, ? FROM access_namespaces n, access_principals p
WHERE n.name = ? AND p.kind = ? AND p.subject_id = ?
ON CONFLICT (namespace, kind, subject_id) DO UPDATE SET role = excluded.role`, c.role, namespace, p.Kind, p.SubjectID)
		result.Role = c.role
		result.PreviousAssignment = &previous
		result.ResultingAssignment = new(AssignmentState(c.role))
	case OpRemoveAssignment:
		var previous AssignmentState
		err = notFound(tx.QueryRowContext(ctx, `DELETE FROM access_assignments
WHERE namespace = ? AND kind = ? AND subject_id = ? RETURNING role`, namespace, p.Kind, p.SubjectID).Scan(&previous))
		result.PreviousAssignment = &previous
		result.ResultingAssignment = new(AssignmentUnassigned)
	case OpSetAdmin:
		err = affect(ctx, tx, ErrNotFound, `UPDATE access_principals SET access_admin = ? WHERE kind = ? AND subject_id = ?`, *c.admin, p.Kind, p.SubjectID)
		result.AccessAdmin = *c.admin
	case OpIssueCredential:
		return issueCredential(ctx, tx, p, c.credential, at)
	case OpRevokeCredential:
		row := tx.QueryRowContext(ctx, `UPDATE access_credentials SET revoked_at = COALESCE(revoked_at, ?)
WHERE id = ? AND kind = ? AND subject_id = ? RETURNING `+credentialColumns, at.UnixNano(), key.Target.CredentialID, p.Kind, p.SubjectID)
		var metadata CredentialMetadata
		metadata, err = scanCredential(row)
		if errors.Is(err, sql.ErrNoRows) {
			err = ErrNotFound
		}
		result.Credential = &metadata
	default:
		return Result{}, "", ErrInvalidArgument
	}
	return result, "", err
}

func affect(ctx context.Context, tx *sql.Tx, missing error, query string, args ...any) error {
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return missing
	}
	return err
}

func issueCredential(ctx context.Context, tx *sql.Tx, p identity.Principal, spec CredentialSpec, at time.Time) (Result, string, error) {
	if !spec.ExpiresAt.IsZero() {
		if !spec.ExpiresAt.After(at) {
			return Result{}, "", ErrInvalidArgument
		}
		spec.ExpiresAt = spec.ExpiresAt.UTC()
	}
	var enabled bool
	err := tx.QueryRowContext(ctx, `SELECT enabled FROM access_principals WHERE kind = ? AND subject_id = ?`, p.Kind, p.SubjectID).Scan(&enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return Result{}, "", ErrNotFound
	}
	if err != nil {
		return Result{}, "", err
	}
	if !enabled {
		return Result{}, "", ErrConflict
	}
	id := credentialID()
	bearer := GenerateBearer()
	digest := sha256.Sum256([]byte(bearer))
	metadata := CredentialMetadata{ID: id, CredentialSpec: spec, IssuedAt: at}
	if err := insertCredential(ctx, tx, p, metadata, digest); err != nil {
		return Result{}, "", err
	}
	return Result{Credential: &metadata}, bearer, nil
}

func insertCredential(ctx context.Context, tx *sql.Tx, p identity.Principal, metadata CredentialMetadata, digest [sha256.Size]byte) error {
	var expiry any
	if !metadata.ExpiresAt.IsZero() {
		expiry = metadata.ExpiresAt.UnixNano()
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO access_credentials (id, kind, subject_id, digest, label, issued_at, expires_at)
VALUES (?, ?, ?, ?, ?, ?, ?)`, metadata.ID, p.Kind, p.SubjectID, digest[:], metadata.Label, metadata.IssuedAt.UnixNano(), expiry)
	return err
}

func requireLastAdmin(ctx context.Context, tx *sql.Tx) error {
	var usable bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
SELECT 1 FROM access_principals p
WHERE p.kind = 'user' AND p.enabled = 1 AND p.access_admin = 1 AND EXISTS (
    SELECT 1 FROM access_credentials c WHERE c.kind = p.kind AND c.subject_id = p.subject_id
      AND c.expires_at IS NULL AND c.revoked_at IS NULL))`).Scan(&usable)
	if err == nil && !usable {
		return ErrLastAdmin
	}
	return err
}

const auditColumns = `sequence, request_id, operation, principal_kind, principal_id, namespace, credential_id, actor_kind, actor_id, at, result`
const credentialColumns = `id, label, issued_at, expires_at, revoked_at`

type scanner interface{ Scan(...any) error }

func scanCredential(row scanner) (CredentialMetadata, error) {
	var metadata CredentialMetadata
	var issued int64
	var expiry, revoked sql.NullInt64
	if err := row.Scan(&metadata.ID, &metadata.Label, &issued, &expiry, &revoked); err != nil {
		return CredentialMetadata{}, err
	}
	metadata.IssuedAt = fromUnixNano(issued)
	metadata.ExpiresAt, metadata.RevokedAt = optionalTime(expiry), optionalTime(revoked)
	return metadata, nil
}

// Keep new attribution and intent in the existing JSON payload. Older rows
// have no attribution or comparison state and keep their original intent.
type auditPayload struct {
	Result
	ActorCredentialID  string           `json:"actor_credential_id,omitempty"`
	ExpectedAssignment *AssignmentState `json:"expected_assignment,omitempty"`
}

func scanAudit(row scanner) (AuditEvent, error) {
	var event AuditEvent
	var at int64
	var result []byte
	k := &event.Key
	p := &k.Target.Principal
	if err := row.Scan(&event.Sequence, &k.RequestID, &k.Operation, &p.Kind, &p.SubjectID, &k.Target.Namespace, &k.Target.CredentialID,
		&event.Actor.Kind, &event.Actor.SubjectID, &at, &result); err != nil {
		return AuditEvent{}, err
	}
	event.At = fromUnixNano(at)
	var payload auditPayload
	if err := json.Unmarshal(result, &payload); err != nil {
		return AuditEvent{}, err
	}
	event.Result = payload.Result
	event.ActorCredentialID = payload.ActorCredentialID
	event.expectedAssignment = payload.ExpectedAssignment
	return event, nil
}

func findAudit(ctx context.Context, tx *sql.Tx, requestID string) (AuditEvent, error) {
	return scanAudit(tx.QueryRowContext(ctx, `SELECT `+auditColumns+` FROM access_audit WHERE request_id = ?`, requestID))
}

func insertAudit(ctx context.Context, tx *sql.Tx, event *AuditEvent) error {
	result, err := json.Marshal(auditPayload{Result: event.Result, ActorCredentialID: event.ActorCredentialID, ExpectedAssignment: event.expectedAssignment})
	if err != nil {
		return err
	}
	k, p := event.Key, event.Key.Target.Principal
	return tx.QueryRowContext(ctx, `INSERT INTO access_audit
(request_id, operation, principal_kind, principal_id, namespace, credential_id, actor_kind, actor_id, at, result)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING sequence`, k.RequestID, k.Operation, p.Kind, p.SubjectID, k.Target.Namespace, k.Target.CredentialID,
		event.Actor.Kind, event.Actor.SubjectID, event.At.UnixNano(), string(result)).Scan(&event.Sequence)
}
