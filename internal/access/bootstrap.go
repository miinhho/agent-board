package access

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type BootstrapIntent struct {
	AuthorityID  string
	RequestID    string
	Principal    identity.Principal
	CredentialID string
}

// BootstrapStageReceipt is the offline custody writer's attestation for a
// recoverable artifact. Access checks the binding; it does not write, open, or
// establish the durability of that artifact.
type BootstrapStageReceipt struct {
	Intent       BootstrapIntent
	BearerDigest [sha256.Size]byte
}

type BootstrapState uint8

const (
	BootstrapUnknown BootstrapState = iota
	BootstrapPending
	BootstrapCommitted
	BootstrapSuperseded
)

type BootstrapOutcome struct {
	State   BootstrapState
	Receipt Receipt
}

// Bootstrap commits the already-staged first administrator, or reconciles the
// staged intent against the winner. Never generate another bearer on retry.
func (s *Store) Bootstrap(ctx context.Context, intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (BootstrapOutcome, error) {
	key, digest, err := s.validateBootstrap(intent, stage, bearer)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	defer func() { _ = tx.Rollback() }()
	out, err := s.reconcileBootstrap(ctx, tx, key, digest)
	if err != nil || out.State != BootstrapPending {
		return out, err
	}

	p := intent.Principal
	if _, err := tx.ExecContext(ctx, `INSERT INTO access_principals (kind, subject_id, access_admin) VALUES (?, ?, 1)`, p.Kind, p.SubjectID); err != nil {
		return BootstrapOutcome{}, err
	}
	at := s.now().UTC()
	credential := CredentialMetadata{ID: intent.CredentialID, CredentialSpec: CredentialSpec{Label: "bootstrap"}, IssuedAt: at}
	if err := insertCredential(ctx, tx, p, credential, digest); err != nil {
		return BootstrapOutcome{}, err
	}
	event := AuditEvent{Key: key, Actor: p, At: at, Result: Result{AccessAdmin: true, Credential: &credential}}
	if err := insertAudit(ctx, tx, &event); err != nil {
		return BootstrapOutcome{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO access_bootstrap (singleton, request_id) VALUES (1, ?)`, intent.RequestID); err != nil {
		return BootstrapOutcome{}, err
	}
	if err := tx.Commit(); err != nil {
		return BootstrapOutcome{}, err
	}
	return BootstrapOutcome{State: BootstrapCommitted, Receipt: Receipt{AuthorityID: s.id, Event: event}}, nil
}

func (s *Store) ReconcileBootstrap(ctx context.Context, intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (BootstrapOutcome, error) {
	key, digest, err := s.validateBootstrap(intent, stage, bearer)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return BootstrapOutcome{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return s.reconcileBootstrap(ctx, tx, key, digest)
}

// CheckEnrolled gates serving separately from opening a pinned database.
// The offline provisioner may open a pristine store, but no listener may
// accept it as an authority until the enrollment transaction has committed.
func (s *Store) CheckEnrolled(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	_, verifier, err := readBootstrapHistory(ctx, tx)
	if err != nil {
		return err
	}
	if verifier == nil {
		return ErrBootstrapRequired
	}
	clear(verifier)
	return nil
}

func (s *Store) validateBootstrap(intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (ReceiptKey, [sha256.Size]byte, error) {
	key := ReceiptKey{RequestID: intent.RequestID, Operation: OpBootstrap, Target: Target{Principal: intent.Principal, CredentialID: intent.CredentialID}}
	digest, ok := bearerDigest(bearer)
	if !ok || !key.valid() || stage.Intent != intent || subtle.ConstantTimeCompare(digest[:], stage.BearerDigest[:]) != 1 {
		return ReceiptKey{}, [sha256.Size]byte{}, ErrInvalidArgument
	}
	if intent.AuthorityID != s.id {
		return ReceiptKey{}, [sha256.Size]byte{}, ErrAuthorityMismatch
	}
	return key, digest, nil
}

func (s *Store) reconcileBootstrap(ctx context.Context, tx *sql.Tx, key ReceiptKey, digest [sha256.Size]byte) (BootstrapOutcome, error) {
	event, stored, err := readBootstrapHistory(ctx, tx)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	if stored == nil {
		return BootstrapOutcome{State: BootstrapPending}, nil
	}
	if event.Key != key || subtle.ConstantTimeCompare(digest[:], stored) != 1 {
		return BootstrapOutcome{State: BootstrapSuperseded}, nil
	}
	return BootstrapOutcome{State: BootstrapCommitted, Receipt: Receipt{AuthorityID: s.id, Event: event}}, nil
}

func readBootstrapHistory(ctx context.Context, tx *sql.Tx) (AuditEvent, []byte, error) {
	var winner string
	err := tx.QueryRowContext(ctx, `SELECT request_id FROM access_bootstrap WHERE singleton = 1`).Scan(&winner)
	if errors.Is(err, sql.ErrNoRows) {
		var populated bool
		err = tx.QueryRowContext(ctx, `SELECT
    EXISTS (SELECT 1 FROM access_principals) OR EXISTS (SELECT 1 FROM access_credentials)
 OR EXISTS (SELECT 1 FROM access_namespaces) OR EXISTS (SELECT 1 FROM access_assignments)
 OR EXISTS (SELECT 1 FROM access_audit)`).Scan(&populated)
		if err == nil && populated {
			err = ErrBootstrapHistory
		}
		return AuditEvent{}, nil, err
	}
	if err != nil {
		return AuditEvent{}, nil, err
	}

	// Bootstrap is the first audit event and can occur only once.
	event, err := scanAudit(tx.QueryRowContext(ctx, `SELECT `+auditColumns+` FROM access_audit
WHERE sequence = (SELECT MIN(sequence) FROM access_audit)
  AND NOT EXISTS (SELECT 1 FROM access_audit WHERE operation = ? AND request_id <> ?)`, OpBootstrap, winner))
	if errors.Is(err, sql.ErrNoRows) {
		return AuditEvent{}, nil, ErrBootstrapHistory
	}
	if err != nil {
		return AuditEvent{}, nil, err
	}
	key, credential := event.Key, event.Result.Credential
	p := key.Target.Principal
	if key.RequestID != winner || key.Operation != OpBootstrap || !key.valid() || event.Actor != p ||
		!event.Result.AccessAdmin || credential == nil || credential.ID != key.Target.CredentialID ||
		!credential.IssuedAt.Equal(event.At) || !credential.ExpiresAt.IsZero() || !credential.RevokedAt.IsZero() {
		return AuditEvent{}, nil, ErrBootstrapHistory
	}

	// Current administrator status and credential revocation do not change the
	// historical enrollment receipt.
	var stored []byte
	err = tx.QueryRowContext(ctx, `SELECT c.digest
FROM access_credentials c JOIN access_principals p ON (p.kind, p.subject_id) = (c.kind, c.subject_id)
WHERE c.id = ? AND c.kind = ? AND c.subject_id = ?
  AND c.label = ? AND c.issued_at = ? AND c.expires_at IS NULL`,
		credential.ID, p.Kind, p.SubjectID, credential.Label, event.At.UnixNano()).Scan(&stored)
	if errors.Is(err, sql.ErrNoRows) {
		return AuditEvent{}, nil, ErrBootstrapHistory
	}
	if err != nil {
		return AuditEvent{}, nil, err
	}
	if len(stored) != sha256.Size {
		return AuditEvent{}, nil, ErrBootstrapHistory
	}
	return event, stored, nil
}
