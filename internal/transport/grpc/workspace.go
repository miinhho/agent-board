package grpctransport

import (
	"context"
	"errors"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/rpcwire"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const WorkspaceDelegationHeader = "x-agent-board-workspace-delegation"
const WorkspaceCommandDelegationHeader = "agent-board-command-delegation"

func NewWorkspaceServer(service *workspace.Service, delegation *auth.Delegation, policy identity.Namespaces) *WorkspaceServer {
	return &WorkspaceServer{svc: service, delegation: delegation, policy: policy}
}

type WorkspaceServer struct {
	workspacev1.UnimplementedWorkspaceServiceServer
	svc        *workspace.Service
	delegation *auth.Delegation
	policy     identity.Namespaces
}

func (r *WorkspaceServer) CreateWorkspace(ctx context.Context, request *workspacev1.CreateWorkspaceRequest) (*workspacev1.CreateWorkspaceResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	ttl, err := rpcwire.IncomingDuration(request.GetTtl())
	if err != nil {
		return nil, err
	}
	result, err := r.svc.Create(ctx, actor, workspace.CreateRequest{OperationID: request.GetOperationId(), Image: request.GetImage(), TTL: ttl})
	if err != nil {
		if errors.Is(err, workspace.ErrCreateUnknown) {
			outcome := status.New(codes.FailedPrecondition, workspace.ErrCreateUnknown.Error())
			detailed, detailErr := outcome.WithDetails(&workspacev1.CreateWorkspaceOutcomeUnknown{})
			if detailErr == nil {
				outcome = detailed
			}
			return nil, outcome.Err()
		}
		return nil, workspaceError(err)
	}
	return &workspacev1.CreateWorkspaceResponse{Workspace: workspaceProto(result)}, nil
}
func (r *WorkspaceServer) GetWorkspace(ctx context.Context, request *workspacev1.GetWorkspaceRequest) (*workspacev1.GetWorkspaceResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	result, err := r.svc.Get(ctx, actor, request.GetWorkspaceId())
	if err != nil {
		return nil, workspaceError(err)
	}
	return &workspacev1.GetWorkspaceResponse{Workspace: workspaceProto(result)}, nil
}
func (r *WorkspaceServer) InspectWorkspace(ctx context.Context, request *workspacev1.InspectWorkspaceRequest) (*workspacev1.InspectWorkspaceResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	result, err := r.svc.Inspect(ctx, actor, request.GetWorkspaceId(), request.GetObserveProvider())
	if err != nil {
		return nil, workspaceError(err)
	}
	observed := result.ProviderObservation
	return &workspacev1.InspectWorkspaceResponse{
		Workspace: &workspacev1.WorkspaceInspectionBinding{
			Id:                result.Workspace.ID,
			Image:             result.Workspace.Image,
			RecordedExpiresAt: rpcwire.OptionalTime(result.Workspace.RecordedExpiresAt),
			DeletionRecorded:  result.Workspace.DeletionRecorded,
		},
		BindingReadAt: rpcwire.OptionalTime(result.BindingReadAt),
		ProviderObservation: &workspacev1.WorkspaceProviderObservation{
			Status:            workspaceObservationStatusProto(observed.Status),
			CheckedAt:         rpcwire.OptionalTime(observed.CheckedAt),
			ProviderState:     observed.ProviderState,
			ProviderExpiresAt: rpcwire.OptionalTime(observed.ProviderExpiresAt),
		},
	}, nil
}
func (r *WorkspaceServer) DeleteWorkspace(ctx context.Context, request *workspacev1.DeleteWorkspaceRequest) (*workspacev1.DeleteWorkspaceResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	return &workspacev1.DeleteWorkspaceResponse{}, workspaceError(r.svc.Delete(ctx, actor, request.GetWorkspaceId()))
}
func (r *WorkspaceServer) RunCommand(ctx context.Context, request *workspacev1.RunCommandRequest) (*workspacev1.RunCommandResponse, error) {
	actor, err := r.commandActor(ctx, request.GetWorkspaceId(), request.GetAttemptId(), false)
	if err != nil {
		return nil, err
	}
	result, err := r.svc.Run(ctx, actor, request.GetWorkspaceId(), workspace.Command{AttemptID: request.GetAttemptId(), Argv: request.GetArgv(), Env: request.GetEnv()})
	if err != nil {
		return nil, workspaceError(err)
	}
	return &workspacev1.RunCommandResponse{ExitCode: int32(result.ExitCode)}, nil
}

func (r *WorkspaceServer) StopAttemptCommand(ctx context.Context, request *workspacev1.StopAttemptCommandRequest) (*workspacev1.StopAttemptCommandResponse, error) {
	actor, err := r.commandActor(ctx, request.GetWorkspaceId(), request.GetAttemptId(), true)
	if err != nil {
		return nil, err
	}
	confirmed, err := r.svc.StopAttempt(ctx, actor, request.GetWorkspaceId(), request.GetAttemptId())
	if err != nil {
		return nil, workspaceError(err)
	}
	return &workspacev1.StopAttemptCommandResponse{Confirmed: confirmed}, nil
}

func (r *WorkspaceServer) commandActor(ctx context.Context, workspaceID, attemptID string, stop bool) (identity.Actor, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return identity.Actor{}, err
	}
	if actor.Kind != identity.Workload && attemptID == "" && !stop {
		return actor, nil
	}
	tokens := metadata.ValueFromIncomingContext(ctx, WorkspaceDelegationHeader)
	if actor.Kind != identity.Workload || r.delegation == nil || len(tokens) != 1 {
		return identity.Actor{}, status.Error(codes.PermissionDenied, "Workspace execution delegation required")
	}
	if attemptID != "" || stop {
		actor, err = r.delegation.VerifyAttempt(tokens[0], actor, workspaceID, attemptID, stop, time.Now())
	} else {
		actor, err = r.delegation.Verify(tokens[0], actor, workspaceID, time.Now())
	}
	if err != nil {
		return identity.Actor{}, status.Error(codes.PermissionDenied, auth.ErrDelegation.Error())
	}
	if _, err := r.policy.Admit(actor.Namespace, actor.Principal); err != nil {
		return identity.Actor{}, status.Error(codes.PermissionDenied, identity.ErrNamespaceDenied.Error())
	}
	return actor, nil
}

func (r *WorkspaceServer) ListWorkspaces(ctx context.Context, request *workspacev1.ListWorkspacesRequest) (*workspacev1.ListWorkspacesResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.List(ctx, actor, request.GetAfterWorkspaceId(), int(request.GetPageSize()))
	if err != nil {
		return nil, workspaceError(err)
	}
	result := &workspacev1.ListWorkspacesResponse{NextAfterWorkspaceId: next, Workspaces: make([]*workspacev1.WorkspaceSummary, len(items))}
	for i, item := range items {
		result.Workspaces[i] = &workspacev1.WorkspaceSummary{Id: item.ID, Image: item.Image, RecordedExpiresAt: rpcwire.OptionalTime(item.RecordedExpiresAt)}
	}
	return result, nil
}

func workspaceObservationStatusProto(value workspace.ProviderObservationStatus) workspacev1.WorkspaceProviderObservationStatus {
	switch value {
	case workspace.ProviderNotQueried:
		return workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_NOT_QUERIED
	case workspace.ProviderPresent:
		return workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_PRESENT
	case workspace.ProviderAbsent:
		return workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_ABSENT
	case workspace.ProviderUnavailable:
		return workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_UNAVAILABLE
	default:
		return workspacev1.WorkspaceProviderObservationStatus_WORKSPACE_PROVIDER_OBSERVATION_STATUS_UNSPECIFIED
	}
}

func workspaceProto(value workspace.Workspace) *workspacev1.Workspace {
	return &workspacev1.Workspace{Id: value.ID, Image: value.Image, State: value.State, ExpiresAt: rpcwire.OptionalTime(value.ExpiresAt)}
}
func workspaceError(err error) error {
	return rpcwire.PublicError(err,
		rpcwire.ErrorCode{Err: workspace.ErrUnauthorized, Code: codes.PermissionDenied}, rpcwire.ErrorCode{Err: workspace.ErrNotFound, Code: codes.NotFound},
		rpcwire.ErrorCode{Err: workspace.ErrInvalidArgument, Code: codes.InvalidArgument}, rpcwire.ErrorCode{Err: workspace.ErrCreateConflict, Code: codes.AlreadyExists},
		rpcwire.ErrorCode{Err: workspace.ErrCreateRejected, Code: codes.Unavailable}, rpcwire.ErrorCode{Err: workspace.ErrCreatePolicyUnavailable, Code: codes.FailedPrecondition})
}
