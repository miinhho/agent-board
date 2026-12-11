package grpctransport

import (
	"context"
	"errors"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type DirectWorkspace struct {
	*WorkspaceServer
	service *workspace.PolicyService
	decide  func(context.Context, string, string) (access.Admission, error)
}

func NewDirectWorkspace(service *workspace.PolicyService, decide func(context.Context, string, string) (access.Admission, error)) *DirectWorkspace {
	return &DirectWorkspace{WorkspaceServer: &WorkspaceServer{svc: service.Service}, service: service, decide: decide}
}

type workspaceDirectCommandCheckKey struct{}

func (r *DirectWorkspace) Admit(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	var requireOperator, command bool
	switch info.FullMethod {
	case workspacev1.WorkspaceService_CreateWorkspace_FullMethodName,
		workspacev1.WorkspaceService_GetWorkspace_FullMethodName,
		workspacev1.WorkspaceService_ListWorkspaces_FullMethodName,
		workspacev1.WorkspaceService_InspectWorkspace_FullMethodName,
		workspacev1.WorkspaceService_DeleteWorkspace_FullMethodName:
	case workspacev1.WorkspaceCreatePolicyService_GetCreatePolicy_FullMethodName,
		workspacev1.WorkspaceCreatePolicyService_SetCreatePolicy_FullMethodName:
		requireOperator = true
	case workspacev1.WorkspaceService_RunCommand_FullMethodName:
		command = true
	default:
		return nil, status.Error(codes.Unimplemented, "RPC is not exposed by direct Workspace")
	}
	bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	namespace := req.(interface{ GetNamespace() string }).GetNamespace()
	decision, err := r.decide(ctx, bearer, namespace)
	if err != nil {
		return nil, err
	}
	if decision.Principal.Kind != identity.User || (requireOperator && decision.Role != access.Operator) {
		return nil, status.Error(codes.PermissionDenied, "Workspace requires a user with the applicable namespace role")
	}
	actor := identity.Actor{Principal: decision.Principal, Namespace: decision.Namespace}
	ctx = rpcauth.WithScopedActor(ctx, actor, requireOperator)
	if command {
		if req.(*workspacev1.RunCommandRequest).GetAttemptId() != "" ||
			len(metadata.ValueFromIncomingContext(ctx, WorkspaceDelegationHeader)) != 0 ||
			len(metadata.ValueFromIncomingContext(ctx, WorkspaceCommandDelegationHeader)) != 0 {
			return nil, status.Error(codes.PermissionDenied, "direct Workspace does not accept delegated commands")
		}
		check := func(submitCtx context.Context) error {
			current, err := r.decide(submitCtx, bearer, namespace)
			if err != nil {
				return err
			}
			if current.Principal != actor.Principal || current.CredentialID != decision.CredentialID {
				return status.Error(codes.Unavailable, "Access subject or credential changed before submission")
			}
			return nil
		}
		ctx = context.WithValue(ctx, workspaceDirectCommandCheckKey{}, check)
	}
	return next(ctx, req)
}

func (r *DirectWorkspace) RunCommand(ctx context.Context, req *workspacev1.RunCommandRequest) (*workspacev1.RunCommandResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	check, _ := ctx.Value(workspaceDirectCommandCheckKey{}).(func(context.Context) error)
	result, err := r.service.RunDirect(ctx, actor, req.GetWorkspaceId(), workspace.Command{Argv: req.GetArgv(), Env: req.GetEnv()}, check)
	var refused *workspace.DirectCommandNotSubmitted
	switch {
	case errors.As(err, &refused):
		if errors.Is(refused, workspace.ErrDirectCommandUnavailable) {
			return nil, status.Error(codes.Unavailable, workspace.ErrDirectCommandUnavailable.Error())
		}
		return nil, refused.Unwrap()
	case err != nil:
		return nil, workspaceError(err)
	}
	return &workspacev1.RunCommandResponse{ExitCode: int32(result.ExitCode)}, nil
}
