package app

import (
	"context"
	"crypto/tls"
	"errors"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/policyrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type directWorkspace struct {
	workspaceRPC
	service   *workspace.PolicyService
	authority string
	source    scopedAdmission
}

type directCommandCheckKey struct{}

// The selected receiver shares the managed service but not the legacy auth
// chain. The launcher owns its listener, Access link, service and store.
func newDirectWorkspaceReceiver(tlsConfig *tls.Config, service *workspace.PolicyService, authority string, source scopedAdmission, opts ...grpc.ServerOption) (*grpc.Server, error) {
	if tlsConfig == nil || len(tlsConfig.Certificates) == 0 || service == nil || authority == "" || source == nil {
		return nil, errors.New("direct Workspace requires TLS, a managed service and a selected Access authority")
	}
	policy, err := policyrpc.New(service, func(ctx context.Context) (identity.Principal, error) {
		actor, err := actorFrom(ctx)
		return actor.Principal, err
	})
	if err != nil {
		return nil, err
	}
	receiver := &directWorkspace{workspaceRPC: workspaceRPC{svc: service.Service}, service: service, authority: authority, source: source}
	server := roleGRPC(tlsConfig, append(opts, grpc.UnaryInterceptor(receiver.admit), grpc.WaitForHandlers(true))...)
	workspacev1.RegisterWorkspaceServiceServer(server, receiver)
	workspacev1.RegisterWorkspaceCreatePolicyServiceServer(server, policy)
	return server, nil
}

func (r *directWorkspace) admit(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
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
	bearer, err := admissionBearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	namespace := req.(interface{ GetNamespace() string }).GetNamespace()
	decision, err := decideScope(ctx, r.source, r.authority, bearer, namespace)
	if err != nil {
		return nil, err
	}
	if decision.Principal.Kind != identity.User || (requireOperator && decision.Role != access.Operator) {
		return nil, status.Error(codes.PermissionDenied, "Workspace requires a user with the applicable namespace role")
	}
	actor := identity.Actor{Principal: decision.Principal, Namespace: decision.Namespace}
	ctx = context.WithValue(ctx, actorKey{}, actor)
	if requireOperator {
		ctx = context.WithValue(ctx, operatorKey{}, actor)
	}
	if command {
		if req.(*workspacev1.RunCommandRequest).GetAttemptId() != "" ||
			len(metadata.ValueFromIncomingContext(ctx, delegationHeader)) != 0 ||
			len(metadata.ValueFromIncomingContext(ctx, commandDelegationHeader)) != 0 {
			return nil, status.Error(codes.PermissionDenied, "direct Workspace does not accept delegated commands")
		}
		check := func(submitCtx context.Context) error {
			current, err := decideScope(submitCtx, r.source, r.authority, bearer, namespace)
			if err != nil {
				return err
			}
			if current.Principal != actor.Principal || current.CredentialID != decision.CredentialID {
				return status.Error(codes.Unavailable, "Access subject or credential changed before submission")
			}
			return nil
		}
		ctx = context.WithValue(ctx, directCommandCheckKey{}, check)
	}
	return next(ctx, req)
}

func (r *directWorkspace) RunCommand(ctx context.Context, req *workspacev1.RunCommandRequest) (*workspacev1.RunCommandResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	check, _ := ctx.Value(directCommandCheckKey{}).(func(context.Context) error)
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
