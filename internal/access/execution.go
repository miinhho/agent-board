package access

import (
	"context"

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
	return readSnapshot(ctx, s, bearer, false, func(r Reader, caller Caller) (ExecutionPairAdmission, error) {
		if caller.Principal != workload {
			return ExecutionPairAdmission{}, ErrPermissionDenied
		}
		if _, err := namespaceRole(ctx, r, namespace, workload); err != nil {
			return ExecutionPairAdmission{}, err
		}
		enabled, err := r.HasEnabledAssignment(ctx, namespace, owner)
		if err != nil {
			return ExecutionPairAdmission{}, err
		}
		if !enabled {
			return ExecutionPairAdmission{}, ErrPermissionDenied
		}
		return ExecutionPairAdmission{AuthorityID: caller.AuthorityID, Namespace: namespace, OwnerID: ownerID, WorkloadID: workload.SubjectID}, nil
	})
}
