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
