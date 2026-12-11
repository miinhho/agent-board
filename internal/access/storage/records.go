package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type records struct {
	db queryConn
	q  *querySet
}

var _ access.Writer = records{}

func (r records) CredentialCaller(ctx context.Context, digest [sha256.Size]byte) (access.Caller, time.Time, error) {
	result, err := r.q.CredentialCaller(ctx, r.db, sqlitegen.CredentialCallerParams{Digest: digest[:]})
	return result.caller, result.expires, notFound(err)
}

func (r records) PushCredentialExpiry(ctx context.Context, owner identity.Actor, id string) (time.Time, error) {
	at, err := r.q.PushCredentialExpiry(ctx, r.db, sqlitegen.PushCredentialExpiryParams{ID: id, Kind: string(owner.Kind), SubjectID: owner.SubjectID, Namespace: owner.Namespace})
	return optionalTime(at), notFound(err)
}

func (r records) AssignmentsForCaller(ctx context.Context, p identity.Principal) ([]access.Assignment, error) {
	return r.q.AssignmentsForCaller(ctx, r.db, sqlitegen.AssignmentsForCallerParams{Kind: string(p.Kind), SubjectID: p.SubjectID})
}

func (r records) AssignmentRole(ctx context.Context, namespace string, p identity.Principal) (access.Role, error) {
	role, err := r.q.AssignmentRole(ctx, r.db, sqlitegen.AssignmentRoleParams{Namespace: namespace, Kind: string(p.Kind), SubjectID: p.SubjectID})
	return access.Role(role), notFound(err)
}

func (r records) HasEnabledAssignment(ctx context.Context, namespace string, p identity.Principal) (bool, error) {
	_, err := r.q.EnabledAssignment(ctx, r.db, sqlitegen.EnabledAssignmentParams{Namespace: namespace, Kind: string(p.Kind), SubjectID: p.SubjectID})
	return exists(err)
}

func (r records) EnabledWorkloads(ctx context.Context, namespace, after string, limit int) ([]string, error) {
	return r.q.EnabledWorkloads(ctx, r.db, sqlitegen.EnabledWorkloadsParams{Namespace: namespace, AfterID: after, PageLimit: int64(limit)})
}

func (r records) Principals(ctx context.Context, namespace string, after identity.Principal, limit int) ([]access.PrincipalMetadata, error) {
	if namespace == "" {
		return r.q.Principals(ctx, r.db, sqlitegen.PrincipalsParams{AfterKind: string(after.Kind), AfterID: after.SubjectID, PageLimit: int64(limit)})
	}
	return r.q.NamespacePrincipals(ctx, r.db, sqlitegen.NamespacePrincipalsParams{Namespace: namespace, AfterKind: string(after.Kind), AfterID: after.SubjectID, PageLimit: int64(limit)})
}

func (r records) Namespaces(ctx context.Context, after string, limit int) ([]string, error) {
	return r.q.Namespaces(ctx, r.db, sqlitegen.NamespacesParams{AfterName: after, PageLimit: int64(limit)})
}

func (r records) Principal(ctx context.Context, p identity.Principal) (access.PrincipalMetadata, error) {
	principal, err := r.q.Principal(ctx, r.db, sqlitegen.PrincipalParams{Kind: string(p.Kind), SubjectID: p.SubjectID})
	return principal, notFound(err)
}

func (r records) NamespaceExists(ctx context.Context, name string) (bool, error) {
	_, err := r.q.Namespace(ctx, r.db, sqlitegen.NamespaceParams{Name: name})
	return exists(err)
}

func (r records) PrincipalAssignments(ctx context.Context, p identity.Principal, after string, limit int) ([]access.Assignment, error) {
	return r.q.PrincipalAssignments(ctx, r.db, sqlitegen.PrincipalAssignmentsParams{Kind: string(p.Kind), SubjectID: p.SubjectID, AfterName: after, PageLimit: int64(limit)})
}

func (r records) PrincipalCredentials(ctx context.Context, p identity.Principal, after string, limit int) ([]access.CredentialMetadata, error) {
	return r.q.PrincipalCredentials(ctx, r.db, sqlitegen.PrincipalCredentialsParams{Kind: string(p.Kind), SubjectID: p.SubjectID, AfterID: after, PageLimit: int64(limit)})
}

func (r records) NamespaceAssignments(ctx context.Context, namespace string, after identity.Principal, limit int) ([]access.Assignment, error) {
	return r.q.NamespaceAssignments(ctx, r.db, sqlitegen.NamespaceAssignmentsParams{Namespace: namespace, AfterKind: string(after.Kind), AfterID: after.SubjectID, PageLimit: int64(limit)})
}

func (r records) AuditEvent(ctx context.Context, requestID string) (access.AuditEvent, error) {
	event, err := r.q.AuditEvent(ctx, r.db, sqlitegen.AuditEventParams{RequestID: requestID})
	return event, notFound(err)
}

func (r records) AuditEvents(ctx context.Context, after int64, limit int) ([]access.AuditEvent, error) {
	return r.q.AuditEvents(ctx, r.db, sqlitegen.AuditEventsParams{AfterSequence: after, PageLimit: int64(limit)})
}

func (r records) BootstrapRequest(ctx context.Context) (string, error) {
	request, err := r.q.BootstrapRequest(ctx, r.db)
	return request, notFound(err)
}

func (r records) HasAuthorityRecords(ctx context.Context) (bool, error) {
	return r.q.HasAuthorityRecords(ctx, r.db)
}

func (r records) FirstAuditIsOnlyBootstrap(ctx context.Context, requestID string) (access.AuditEvent, error) {
	event, err := r.q.FirstAuditIsOnlyBootstrap(ctx, r.db, sqlitegen.FirstAuditIsOnlyBootstrapParams{Winner: requestID})
	return event, notFound(err)
}

func (r records) BootstrapVerifier(ctx context.Context, p identity.Principal, c access.CredentialMetadata) ([]byte, error) {
	digest, err := r.q.BootstrapVerifier(ctx, r.db, sqlitegen.BootstrapVerifierParams{ID: c.ID, Kind: string(p.Kind), SubjectID: p.SubjectID, Label: c.Label, IssuedAt: c.IssuedAt.UnixNano()})
	return digest, notFound(err)
}

func (r records) InsertPrincipal(ctx context.Context, p identity.Principal, admin bool) error {
	return r.q.InsertPrincipal(ctx, r.db, sqlitegen.InsertPrincipalParams{Kind: string(p.Kind), SubjectID: p.SubjectID, Enabled: 1, AccessAdmin: flag(admin)})
}

func (r records) DisablePrincipal(ctx context.Context, p identity.Principal) error {
	return r.q.DisablePrincipal(ctx, r.db, sqlitegen.DisablePrincipalParams{Kind: string(p.Kind), SubjectID: p.SubjectID})
}

func (r records) InsertNamespace(ctx context.Context, namespace string) error {
	return r.q.InsertNamespace(ctx, r.db, sqlitegen.InsertNamespaceParams{Name: namespace})
}

func (r records) InsertAssignment(ctx context.Context, a access.Assignment) error {
	return r.q.InsertAssignment(ctx, r.db, sqlitegen.InsertAssignmentParams{Namespace: a.Namespace, Kind: string(a.Principal.Kind), SubjectID: a.Principal.SubjectID, Role: string(a.Role)})
}

func (r records) UpdateAssignment(ctx context.Context, a access.Assignment) error {
	return r.q.UpdateAssignment(ctx, r.db, sqlitegen.UpdateAssignmentParams{Namespace: a.Namespace, Kind: string(a.Principal.Kind), SubjectID: a.Principal.SubjectID, Role: string(a.Role)})
}

func (r records) DeleteAssignment(ctx context.Context, namespace string, p identity.Principal) error {
	return r.q.DeleteAssignment(ctx, r.db, sqlitegen.DeleteAssignmentParams{Namespace: namespace, Kind: string(p.Kind), SubjectID: p.SubjectID})
}

func (r records) SetAdmin(ctx context.Context, p identity.Principal, admin bool) error {
	return r.q.SetAdmin(ctx, r.db, sqlitegen.SetAdminParams{Kind: string(p.Kind), SubjectID: p.SubjectID, AccessAdmin: flag(admin)})
}

func (r records) InsertCredential(ctx context.Context, p identity.Principal, c access.CredentialMetadata, digest [sha256.Size]byte) error {
	return r.q.InsertCredential(ctx, r.db, sqlitegen.InsertCredentialParams{
		ID: c.ID, Kind: string(p.Kind), SubjectID: p.SubjectID, Digest: digest[:], Label: c.Label, IssuedAt: c.IssuedAt.UnixNano(), ExpiresAt: nullableTime(c.ExpiresAt),
	})
}

func (r records) RevokeCredential(ctx context.Context, p identity.Principal, id string, at time.Time) (access.CredentialMetadata, error) {
	if err := r.q.RevokeCredential(ctx, r.db, sqlitegen.RevokeCredentialParams{ID: id, Kind: string(p.Kind), SubjectID: p.SubjectID, At: nullableTime(at)}); err != nil {
		return access.CredentialMetadata{}, err
	}
	credential, err := r.q.Credential(ctx, r.db, sqlitegen.CredentialParams{ID: id, Kind: string(p.Kind), SubjectID: p.SubjectID})
	return credential, notFound(err)
}

func (r records) HasUsableAdmin(ctx context.Context) (bool, error) {
	_, err := r.q.UsableAdmin(ctx, r.db)
	return exists(err)
}

func (r records) AppendAudit(ctx context.Context, event access.AuditEvent) (int64, error) {
	sequence, err := r.q.LastAuditSequence(ctx, r.db)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	sequence++
	payload, err := json.Marshal(auditPayload{Result: event.Result, ActorCredentialID: event.ActorCredentialID, ExpectedAssignment: event.ExpectedAssignment})
	if err != nil {
		return 0, err
	}
	k, p := event.Key, event.Key.Target.Principal
	return sequence, r.q.InsertAudit(ctx, r.db, sqlitegen.InsertAuditParams{
		Sequence: sequence, RequestID: k.RequestID, Operation: string(k.Operation), PrincipalKind: string(p.Kind), PrincipalID: p.SubjectID,
		Namespace: k.Target.Namespace, CredentialID: k.Target.CredentialID, ActorKind: string(event.Actor.Kind), ActorID: event.Actor.SubjectID,
		At: event.At.UnixNano(), Result: string(payload),
	})
}

func (r records) RecordBootstrap(ctx context.Context, requestID string) error {
	return r.q.RecordBootstrap(ctx, r.db, sqlitegen.RecordBootstrapParams{RequestID: requestID})
}

func notFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return access.ErrNotFound
	}
	return err
}

func exists(err error) (bool, error) {
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func flag(on bool) int16 {
	if on {
		return 1
	}
	return 0
}

func optionalTime(at sql.NullInt64) time.Time {
	if !at.Valid {
		return time.Time{}
	}
	return time.Unix(0, at.Int64).UTC()
}

func nullableTime(at time.Time) sql.NullInt64 {
	if at.IsZero() {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: at.UnixNano(), Valid: true}
}
