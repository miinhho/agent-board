package grpctransport

import (
	"context"
	"errors"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	wire "github.com/miinhho/agent-board/internal/transport/grpc/wire/workspaceexecutionv1"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const trackedGrantHeader = "x-agent-board-tracked-grant"

type trackedWorkspaceServer struct {
	wire.UnimplementedWorkspaceExecutionServer
	commands *workspace.TrackedCommands
}

func RegisterTrackedWorkspace(registrar grpc.ServiceRegistrar, commands *workspace.TrackedCommands) {
	wire.RegisterWorkspaceExecutionServer(registrar, &trackedWorkspaceServer{commands: commands})
}

func trackedGrant(ctx context.Context) string {
	header := metadata.ValueFromIncomingContext(ctx, trackedGrantHeader)
	if len(header) == 1 {
		return header[0]
	}
	return ""
}

func (s *trackedWorkspaceServer) Run(ctx context.Context, req *workspacev1.RunCommandRequest) (*wire.RunResponse, error) {
	bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	result, err := s.commands.Launch(ctx, workspace.TrackedLaunch{
		Target: auth.TrackedTarget{Namespace: req.GetNamespace(), Workspace: req.GetWorkspaceId(), Attempt: req.GetAttemptId()},
		Grant:  trackedGrant(ctx), Bearer: bearer, Argv: req.GetArgv(), Env: req.GetEnv(),
	})
	switch {
	case errors.Is(err, auth.ErrDelegation):
		return nil, status.Error(codes.PermissionDenied, "invalid tracked launch grant")
	case errors.Is(err, workspace.ErrTrackedAdmissionUnavailable):
		return nil, status.Error(codes.Unavailable, "tracked launch unavailable")
	case err != nil:
		return nil, workspaceError(err)
	}
	switch result.Refusal {
	case workspace.LaunchDenied:
		return &wire.RunResponse{Outcome: &wire.RunResponse_NotSubmitted{NotSubmitted: wire.AdmissionRefusal_ADMISSION_REFUSAL_DENIED}}, nil
	case workspace.LaunchUnavailable:
		return &wire.RunResponse{Outcome: &wire.RunResponse_NotSubmitted{NotSubmitted: wire.AdmissionRefusal_ADMISSION_REFUSAL_UNAVAILABLE}}, nil
	default:
		return &wire.RunResponse{Outcome: &wire.RunResponse_Completed{Completed: &workspacev1.RunCommandResponse{ExitCode: int32(result.ExitCode)}}}, nil
	}
}

func (s *trackedWorkspaceServer) Stop(ctx context.Context, req *workspacev1.StopAttemptCommandRequest) (*workspacev1.StopAttemptCommandResponse, error) {
	if len(metadata.ValueFromIncomingContext(ctx, "authorization")) != 0 {
		return nil, status.Error(codes.PermissionDenied, "invalid tracked cleanup grant")
	}
	confirmed, err := s.commands.Stop(ctx, workspace.TrackedStop{
		Target: auth.TrackedTarget{Namespace: req.GetNamespace(), Workspace: req.GetWorkspaceId(), Attempt: req.GetAttemptId()}, Grant: trackedGrant(ctx),
	})
	if errors.Is(err, auth.ErrDelegation) {
		return nil, status.Error(codes.PermissionDenied, "invalid tracked cleanup grant")
	}
	if err != nil {
		return nil, workspaceError(err)
	}
	return &workspacev1.StopAttemptCommandResponse{Confirmed: confirmed}, nil
}

type TrackedWorkspaceClient struct{ client wire.WorkspaceExecutionClient }

func NewTrackedWorkspaceClient(conn grpc.ClientConnInterface) TrackedWorkspaceClient {
	return TrackedWorkspaceClient{client: wire.NewWorkspaceExecutionClient(conn)}
}

func (c TrackedWorkspaceClient) Launch(ctx context.Context, launch workspace.TrackedLaunch) (workspace.TrackedLaunchResult, error) {
	ctx = metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, launch.Bearer), trackedGrantHeader, launch.Grant)
	res, err := c.client.Run(ctx, &workspacev1.RunCommandRequest{Namespace: launch.Target.Namespace, WorkspaceId: launch.Target.Workspace,
		AttemptId: launch.Target.Attempt, Argv: launch.Argv, Env: launch.Env})
	if err != nil {
		return workspace.TrackedLaunchResult{}, err
	}
	if completed := res.GetCompleted(); completed != nil {
		return workspace.TrackedLaunchResult{RunResult: workspace.RunResult{ExitCode: int(completed.GetExitCode())}}, nil
	}
	switch res.GetNotSubmitted() {
	case wire.AdmissionRefusal_ADMISSION_REFUSAL_DENIED:
		return workspace.TrackedLaunchResult{Refusal: workspace.LaunchDenied}, nil
	case wire.AdmissionRefusal_ADMISSION_REFUSAL_UNAVAILABLE:
		return workspace.TrackedLaunchResult{Refusal: workspace.LaunchUnavailable}, nil
	default:
		return workspace.TrackedLaunchResult{}, errors.New("missing tracked launch outcome")
	}
}

func (c TrackedWorkspaceClient) Stop(ctx context.Context, stop workspace.TrackedStop) (bool, error) {
	res, err := c.client.Stop(metadata.AppendToOutgoingContext(ctx, trackedGrantHeader, stop.Grant), &workspacev1.StopAttemptCommandRequest{
		Namespace: stop.Target.Namespace, WorkspaceId: stop.Target.Workspace, AttemptId: stop.Target.Attempt,
	})
	return res.GetConfirmed(), err
}

// ConfiguredWorkspaceClient adapts the configured roles' public Workspace API.
type ConfiguredWorkspaceClient struct {
	Client     workspacev1.WorkspaceServiceClient
	Delegation *auth.Delegation
	Workload   func(identity.Actor) (string, string, error)
}

func (c ConfiguredWorkspaceClient) Run(ctx context.Context, owner identity.Actor, workspaceID string, command workspace.Command) (workspace.RunResult, error) {
	ctx, err := c.attemptContext(ctx, owner, workspaceID, command.AttemptID, false)
	if err != nil {
		return workspace.RunResult{}, err
	}
	res, err := c.Client.RunCommand(ctx, &workspacev1.RunCommandRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID,
		AttemptId: command.AttemptID, Argv: command.Argv, Env: command.Env})
	return workspace.RunResult{ExitCode: int(res.GetExitCode())}, err
}

func (c ConfiguredWorkspaceClient) StopAttempt(ctx context.Context, owner identity.Actor, workspaceID, attemptID string) (bool, error) {
	ctx, err := c.attemptContext(ctx, owner, workspaceID, attemptID, true)
	if err != nil {
		return false, err
	}
	res, err := c.Client.StopAttemptCommand(ctx, &workspacev1.StopAttemptCommandRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID, AttemptId: attemptID})
	return res.GetConfirmed(), err
}

func (c ConfiguredWorkspaceClient) attemptContext(ctx context.Context, owner identity.Actor, workspaceID, attemptID string, stop bool) (context.Context, error) {
	workerID, bearer, err := c.Workload(owner)
	if err != nil {
		return nil, err
	}
	grant, err := c.Delegation.IssueAttempt(owner, workerID, workspaceID, attemptID, stop, time.Now())
	if err != nil {
		return nil, err
	}
	return metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, bearer), WorkspaceDelegationHeader, grant), nil
}
