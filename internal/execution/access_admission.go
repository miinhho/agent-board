package execution

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func AdmitWorkloadPair(ctx context.Context, source access.ExecutionPairSource, authority, token string, owner identity.Actor, workload string) error {
	err := access.ReadExecutionPair(ctx, source, authority, token, owner, workload)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch {
	case err == nil:
		return nil
	case errors.Is(err, access.ErrUnauthenticated), errors.Is(err, access.ErrPermissionDenied), errors.Is(err, access.ErrInvalidArgument):
		return ErrUnauthorized
	default:
		return ErrAssignmentAuthorityUnavailable
	}
}

// BindWorkloadAssignment resolves the assigned workload's launch credential
// before asking Access to recheck the exact owner and workload pair.
func BindWorkloadAssignment(bearer func(identity.Actor) string, admit func(context.Context, string, identity.Actor, string) error) WorkloadAssignmentAdmission {
	return func(ctx context.Context, namespace, owner, workload string) error {
		token := bearer(identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workload}})
		if token == "" {
			return ErrAssignmentUnavailable
		}
		err := admit(ctx, token, identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: owner}}, workload)
		if errors.Is(err, ErrUnauthorized) {
			return ErrAssignmentUnavailable
		}
		return err
	}
}
