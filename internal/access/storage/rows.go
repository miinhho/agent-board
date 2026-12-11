package storage

import (
	"database/sql"
	"encoding/json"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type callerResult struct {
	caller  access.Caller
	expires time.Time
}

func callerRecord[T ~struct {
	Kind        string
	SubjectID   string
	AccessAdmin int16
	ID          string
	ExpiresAt   sql.NullInt64
}](row T, err error) (callerResult, error) {
	r := sqlitegen.CredentialCallerRow(row)
	return callerResult{caller: access.Caller{Principal: principal(r.Kind, r.SubjectID), CredentialID: r.ID, AccessAdmin: r.AccessAdmin != 0}, expires: optionalTime(r.ExpiresAt)}, err
}

func principal(kind, id string) identity.Principal {
	return identity.Principal{Kind: identity.Kind(kind), SubjectID: id}
}

type principalFields = struct {
	Kind        string
	SubjectID   string
	Enabled     int16
	AccessAdmin int16
}

func principalRecord[T ~principalFields](row T, err error) (access.PrincipalMetadata, error) {
	r := principalFields(row)
	return access.PrincipalMetadata{Principal: principal(r.Kind, r.SubjectID), Enabled: r.Enabled != 0, AccessAdmin: r.AccessAdmin != 0}, err
}

func principalRows[T ~principalFields](rows []T, err error) ([]access.PrincipalMetadata, error) {
	return convertRows(rows, err, principalRecord[T])
}

func assignmentRows[T ~struct {
	Namespace string
	Kind      string
	SubjectID string
	Role      string
}](rows []T, err error) ([]access.Assignment, error) {
	return convertRows(rows, err, func(row T, err error) (access.Assignment, error) {
		r := sqlitegen.AccessAssignment(row)
		return access.Assignment{Principal: principal(r.Kind, r.SubjectID), Namespace: r.Namespace, Role: access.Role(r.Role)}, err
	})
}

type credentialFields = struct {
	ID        string
	Label     string
	IssuedAt  int64
	ExpiresAt sql.NullInt64
	RevokedAt sql.NullInt64
}

func credentialRecord[T ~credentialFields](row T, err error) (access.CredentialMetadata, error) {
	r := credentialFields(row)
	return access.CredentialMetadata{ID: r.ID, CredentialSpec: access.CredentialSpec{Label: r.Label, ExpiresAt: optionalTime(r.ExpiresAt)}, IssuedAt: time.Unix(0, r.IssuedAt).UTC(), RevokedAt: optionalTime(r.RevokedAt)}, err
}

func credentialRows[T ~credentialFields](rows []T, err error) ([]access.CredentialMetadata, error) {
	return convertRows(rows, err, credentialRecord[T])
}

// Attribution and comparison intent share the existing JSON payload. Receipts
// written before either field was present retain their original meaning.
type auditPayload struct {
	access.Result
	ActorCredentialID  string                  `json:"actor_credential_id,omitempty"`
	ExpectedAssignment *access.AssignmentState `json:"expected_assignment,omitempty"`
}

type auditFields = struct {
	Sequence      int64
	RequestID     string
	Operation     string
	PrincipalKind string
	PrincipalID   string
	Namespace     string
	CredentialID  string
	ActorKind     string
	ActorID       string
	At            int64
	Result        string
}

func auditRecord[T ~auditFields](row T, err error) (access.AuditEvent, error) {
	if err != nil {
		return access.AuditEvent{}, err
	}
	r := auditFields(row)
	var payload auditPayload
	if err := json.Unmarshal([]byte(r.Result), &payload); err != nil {
		return access.AuditEvent{}, err
	}
	return access.AuditEvent{
		Sequence: r.Sequence, Key: access.ReceiptKey{RequestID: r.RequestID, Operation: access.Operation(r.Operation), Target: access.Target{
			Principal: principal(r.PrincipalKind, r.PrincipalID), Namespace: r.Namespace, CredentialID: r.CredentialID,
		}}, Actor: principal(r.ActorKind, r.ActorID), At: time.Unix(0, r.At).UTC(), Result: payload.Result,
		ActorCredentialID: payload.ActorCredentialID, ExpectedAssignment: payload.ExpectedAssignment,
	}, nil
}

func auditRows[T ~auditFields](rows []T, err error) ([]access.AuditEvent, error) {
	return convertRows(rows, err, auditRecord[T])
}

func convertRows[T, R any](rows []T, err error, convert func(T, error) (R, error)) ([]R, error) {
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	out := make([]R, len(rows))
	for i, r := range rows {
		out[i], err = convert(r, nil)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
