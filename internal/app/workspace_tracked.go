package app

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type executionPairAdmission interface {
	AdmitExecutionPair(context.Context, string, string, string, string) (access.ExecutionPairAdmission, error)
}

func admitInstalledPair(ctx context.Context, source executionPairAdmission, authority, token string, owner identity.Actor, workload string) error {
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	pair, err := source.AdmitExecutionPair(call, token, owner.Namespace, owner.SubjectID, workload)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if call.Err() != nil {
		return execution.ErrAssignmentAuthorityUnavailable
	}
	if err != nil {
		switch status.Code(grpctransport.AccessAdmissionError(ctx, err)) {
		case codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument:
			return execution.ErrUnauthorized
		default:
			return execution.ErrAssignmentAuthorityUnavailable
		}
	}
	if pair.AuthorityID != authority || pair.Namespace != owner.Namespace || pair.OwnerID != owner.SubjectID || pair.WorkloadID != workload {
		return execution.ErrAssignmentAuthorityUnavailable
	}
	return nil
}

func newTrackedWorkspace(service *workspace.PolicyService, grants *auth.TrackedGrant, authority string, access executionPairAdmission) *workspace.TrackedCommands {
	return &workspace.TrackedCommands{Service: service, Grants: grants, Admit: func(ctx context.Context, token string, owner identity.Actor, workload string) error {
		err := admitInstalledPair(ctx, access, authority, token, owner, workload)
		switch {
		case errors.Is(err, execution.ErrUnauthorized):
			return workspace.ErrTrackedAdmissionDenied
		case errors.Is(err, execution.ErrAssignmentAuthorityUnavailable):
			return workspace.ErrTrackedAdmissionUnavailable
		default:
			return err
		}
	}}
}
