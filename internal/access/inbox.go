package access

import (
	"context"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const inboxWorkloads = `SELECT a.subject_id
FROM access_assignments a JOIN access_principals p ON (p.kind, p.subject_id) = (a.kind, a.subject_id)
WHERE a.namespace = ? AND a.kind = 'workload' AND p.enabled = 1`

func (s *Store) ListInboxWorkloads(ctx context.Context, bearer, namespace string, page PageRequest[string]) (Page[string, string], error) {
	return readInboxOperator(ctx, s, bearer, namespace, func(tx *sql.Tx) (Page[string, string], error) {
		if page.After != "" && !validPrincipal(identity.Principal{Kind: identity.Workload, SubjectID: page.After}) {
			return Page[string, string]{}, ErrInvalidArgument
		}
		return queryPage(ctx, tx, page.Size, func(r scanner) (string, error) {
			var id string
			err := r.Scan(&id)
			return id, err
		}, func(id string) string { return id }, inboxWorkloads+`
AND a.subject_id > ? ORDER BY a.subject_id LIMIT ?`, namespace, page.After)
	})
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
