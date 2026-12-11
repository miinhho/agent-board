package access

import (
	"context"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type ExecutionPairAdmission struct {
	AuthorityID, Namespace, OwnerID, WorkloadID string
}

// AdmitExecutionPair checks current membership, not Execution assignment or Task ownership.
func (s *Store) AdmitExecutionPair(ctx context.Context, bearer, namespace, ownerID, expectedWorkloadID string) (ExecutionPairAdmission, error) {
	owner := identity.Principal{Kind: identity.User, SubjectID: ownerID}
	workload := identity.Principal{Kind: identity.Workload, SubjectID: expectedWorkloadID}
	if !identity.ValidNamespace(namespace) || !validPrincipal(owner) || !validPrincipal(workload) {
		return ExecutionPairAdmission{}, ErrInvalidArgument
	}
	return readSnapshot(ctx, s, bearer, false, func(tx *sql.Tx, caller Caller) (ExecutionPairAdmission, error) {
		if caller.Principal != workload {
			return ExecutionPairAdmission{}, ErrPermissionDenied
		}
		if _, err := namespaceRole(ctx, tx, namespace, workload); err != nil {
			return ExecutionPairAdmission{}, err
		}
		var admitted int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM access_assignments a
JOIN access_principals p ON (p.kind, p.subject_id) = (a.kind, a.subject_id)
WHERE a.namespace = ? AND a.kind = ? AND a.subject_id = ? AND p.enabled = 1`, namespace, owner.Kind, owner.SubjectID).Scan(&admitted)
		if errors.Is(err, sql.ErrNoRows) {
			return ExecutionPairAdmission{}, ErrPermissionDenied
		}
		if err != nil {
			return ExecutionPairAdmission{}, err
		}
		return ExecutionPairAdmission{AuthorityID: caller.AuthorityID, Namespace: namespace, OwnerID: ownerID, WorkloadID: workload.SubjectID}, nil
	})
}
