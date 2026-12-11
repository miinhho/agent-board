package access

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const inboxWorkloads = `SELECT a.subject_id
FROM access_assignments a JOIN access_principals p ON (p.kind, p.subject_id) = (a.kind, a.subject_id)
WHERE a.namespace = ? AND a.kind = 'workload' AND p.enabled = 1`

func (s *Store) ListInboxWorkloads(ctx context.Context, bearer, namespace string, page PageRequest[string]) (Page[string, string], error) {
	return readInboxOperator(ctx, s, bearer, namespace, func(tx *sql.Tx) (Page[string, string], error) {
		after, err := inboxWorkloadCursor(namespace, page.After)
		if err != nil {
			return Page[string, string]{}, err
		}
		return queryPage(ctx, tx, page.Size, func(r scanner) (string, error) {
			var id string
			err := r.Scan(&id)
			return id, err
		}, func(id string) string {
			return base64.RawURLEncoding.EncodeToString([]byte(inboxWorkloadCursorPrefix + namespace + "\x00" + id))
		}, inboxWorkloads+`
AND a.subject_id > ? ORDER BY a.subject_id LIMIT ?`, namespace, after)
	})
}

const inboxWorkloadCursorPrefix = "inbox-workloads-v1\x00"

// A cursor supplies only a seek key after the operator and namespace are authorized.
func inboxWorkloadCursor(namespace, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	prefix := inboxWorkloadCursorPrefix + namespace + "\x00"
	if len(token) > base64.RawURLEncoding.EncodedLen(len(prefix)+maxSubjectIDBytes) || strings.ContainsAny(token, "\r\n") {
		return "", ErrInvalidArgument
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil {
		return "", ErrInvalidArgument
	}
	id, ok := strings.CutPrefix(string(raw), prefix)
	if !ok || !validText(id, maxSubjectIDBytes) {
		return "", ErrInvalidArgument
	}
	return id, nil
}

func (s *Store) AdmitInboxRegistration(ctx context.Context, bearer, namespace, workloadID string) (identity.Actor, error) {
	return readInboxOperator(ctx, s, bearer, namespace, func(tx *sql.Tx) (identity.Actor, error) {
		owner := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workloadID}}
		if !validPrincipal(owner.Principal) {
			return identity.Actor{}, ErrInvalidArgument
		}
		err := tx.QueryRowContext(ctx, inboxWorkloads+` AND a.subject_id = ?`, namespace, workloadID).Scan(&owner.SubjectID)
		if errors.Is(err, sql.ErrNoRows) {
			return identity.Actor{}, ErrPermissionDenied
		}
		return owner, err
	})
}

func readInboxOperator[T any](ctx context.Context, s *Store, bearer, namespace string, read func(*sql.Tx) (T, error)) (T, error) {
	return readSnapshot(ctx, s, bearer, false, func(tx *sql.Tx, caller Caller) (T, error) {
		var zero T
		if caller.Principal.Kind != identity.User {
			return zero, ErrPermissionDenied
		}
		role, err := namespaceRole(ctx, tx, namespace, caller.Principal)
		if err != nil {
			return zero, err
		}
		if role != Operator {
			return zero, ErrPermissionDenied
		}
		return read(tx)
	})
}
