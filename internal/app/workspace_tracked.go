package app

import (
	"context"
	"crypto/tls"
	"errors"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	wire "github.com/miinhho/agent-board/internal/workspace/executionrpc/workspaceexecutionv1"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const trackedGrantHeader = "x-agent-board-tracked-grant"

type executionPairAdmission interface {
	AdmitExecutionPair(context.Context, string, string, string, string) (access.ExecutionPairAdmission, error)
}

func admitInstalledPair(ctx context.Context, source executionPairAdmission, authority, token string, owner identity.Actor, workload string) error {
	call, cancel := context.WithTimeout(ctx, admissionTimeout)
	defer cancel()
	pair, err := source.AdmitExecutionPair(call, token, owner.Namespace, owner.SubjectID, workload)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if call.Err() != nil {
		return execution.ErrAssignmentAuthorityUnavailable
	}
	if err != nil {
		switch status.Code(admissionError(ctx, err)) {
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

type trackedWorkspace struct {
	wire.UnimplementedWorkspaceExecutionServer
	service   *workspace.PolicyService
	grants    *auth.TrackedGrant
	authority string
	access    executionPairAdmission
}

func (r *trackedWorkspace) receiver(config *tls.Config, opts ...grpc.ServerOption) *grpc.Server {
	server := roleGRPC(config, append(opts, grpc.WaitForHandlers(true))...)
	wire.RegisterWorkspaceExecutionServer(server, r)
	return server
}

func trackedGrant(ctx context.Context) string {
	header := metadata.ValueFromIncomingContext(ctx, trackedGrantHeader)
	if len(header) == 1 {
		return header[0]
	}
	return ""
}

func (r *trackedWorkspace) Run(ctx context.Context, req *workspacev1.RunCommandRequest) (*wire.RunResponse, error) {
	target := auth.TrackedTarget{Namespace: req.GetNamespace(), Workspace: req.GetWorkspaceId(), Attempt: req.GetAttemptId()}
	owner, workload, err := r.grants.VerifyRun(trackedGrant(ctx), target, time.Now())
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, "invalid tracked launch grant")
	}
	token, err := admissionBearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	result, err := r.service.RunTracked(ctx, owner, target.Workspace, workspace.Command{
		AttemptID: target.Attempt, Argv: req.GetArgv(), Env: req.GetEnv(),
	}, func(call context.Context) error {
		return admitInstalledPair(call, r.access, r.authority, token, owner, workload)
	})
	var refused *workspace.TrackedCommandNotSubmitted
	if errors.As(err, &refused) {
		var reason wire.AdmissionRefusal
		switch {
		case errors.Is(refused, execution.ErrUnauthorized):
			reason = wire.AdmissionRefusal_ADMISSION_REFUSAL_DENIED
		case errors.Is(refused, execution.ErrAssignmentAuthorityUnavailable):
			reason = wire.AdmissionRefusal_ADMISSION_REFUSAL_UNAVAILABLE
		default:
			return nil, status.Error(codes.Unavailable, "tracked launch unavailable")
		}
		return &wire.RunResponse{Outcome: &wire.RunResponse_NotSubmitted{NotSubmitted: reason}}, nil
	}
	if err != nil {
		return nil, workspaceError(err)
	}
	return &wire.RunResponse{Outcome: &wire.RunResponse_Completed{Completed: &workspacev1.RunCommandResponse{ExitCode: int32(result.ExitCode)}}}, nil
}

func (r *trackedWorkspace) Stop(ctx context.Context, req *workspacev1.StopAttemptCommandRequest) (*workspacev1.StopAttemptCommandResponse, error) {
	target := auth.TrackedTarget{Namespace: req.GetNamespace(), Workspace: req.GetWorkspaceId(), Attempt: req.GetAttemptId()}
	owner, err := r.grants.VerifyStop(trackedGrant(ctx), target, time.Now())
	if err != nil || len(metadata.ValueFromIncomingContext(ctx, "authorization")) != 0 {
		return nil, status.Error(codes.PermissionDenied, "invalid tracked cleanup grant")
	}
	confirmed, err := r.service.StopAttempt(ctx, owner, target.Workspace, target.Attempt)
	if err != nil {
		return nil, workspaceError(err)
	}
	return &workspacev1.StopAttemptCommandResponse{Confirmed: confirmed}, nil
}

type installedProgramRunner struct {
	local          *trackedWorkspace
	remote         wire.WorkspaceExecutionClient
	grants         *auth.TrackedGrant
	authority      string
	access         executionPairAdmission
	bearer         func(identity.Actor) string
	controlAddress string
	tracer         trace.Tracer
}

func (r installedProgramRunner) Run(ctx context.Context, in execution.AttemptInput) (execution.Outcome, error) {
	owner, workspaceID, attempt := in.Run.Owner, in.Spec.WorkspaceID, in.Attempt.ID
	notSubmitted := func(reason execution.AttemptReason) (execution.Outcome, error) {
		return execution.Outcome{}, &execution.AttemptNotSubmitted{
			Owner: owner, RunID: in.Run.ID, WorkspaceID: workspaceID, AttemptID: attempt, Reason: reason,
		}
	}
	token := r.bearer(identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: in.WorkloadID}})
	if token == "" {
		return notSubmitted(execution.AttemptAdmissionDenied)
	}
	if err := admitInstalledPair(ctx, r.access, r.authority, token, owner, in.WorkloadID); err != nil {
		switch {
		case errors.Is(err, execution.ErrUnauthorized):
			return notSubmitted(execution.AttemptAdmissionDenied)
		case errors.Is(err, execution.ErrAssignmentAuthorityUnavailable):
			return notSubmitted(execution.AttemptAdmissionUnavailable)
		default:
			return execution.Outcome{}, err
		}
	}
	grant, err := r.grants.IssueRun(owner, in.WorkloadID, workspaceID, attempt, time.Now())
	if err != nil {
		return notSubmitted(execution.AttemptAdmissionUnavailable)
	}
	headers := metadata.Pairs(trackedGrantHeader, grant, "authorization", "Bearer "+token)
	req := &workspacev1.RunCommandRequest{WorkspaceId: workspaceID, AttemptId: attempt, Namespace: owner.Namespace, Argv: in.Spec.Argv,
		Env: map[string]string{"AGENT_BOARD_RUN_ID": in.Run.ID, "AGENT_BOARD_ATTEMPT_ID": attempt,
			"AGENT_BOARD_NAMESPACE": owner.Namespace, "AGENT_BOARD_EXECUTION_ADDRESS": r.controlAddress}}
	if r.tracer != nil {
		var span trace.Span
		ctx, span = r.tracer.Start(ctx, "execution.program.run", trace.WithAttributes(
			attribute.String("agent_board.run.id", in.Run.ID),
			attribute.String("agent_board.attempt.id", attempt),
		))
		defer span.End()
		propagation.TraceContext{}.Inject(ctx, commandTraceEnv(req.Env))
	}
	var response *wire.RunResponse
	if r.local != nil {
		response, err = r.local.Run(metadata.NewIncomingContext(ctx, headers), req)
	} else {
		response, err = r.remote.Run(metadata.NewOutgoingContext(ctx, headers), req)
	}
	if err != nil {
		return execution.Outcome{}, err
	}
	if completed := response.GetCompleted(); completed != nil {
		return execution.Outcome{ExitCode: int(completed.GetExitCode())}, nil
	}
	switch response.GetNotSubmitted() {
	case wire.AdmissionRefusal_ADMISSION_REFUSAL_DENIED:
		return notSubmitted(execution.AttemptAdmissionDenied)
	case wire.AdmissionRefusal_ADMISSION_REFUSAL_UNAVAILABLE:
		return notSubmitted(execution.AttemptAdmissionUnavailable)
	default:
		return execution.Outcome{}, errors.New("missing tracked launch outcome")
	}
}

func (r installedProgramRunner) StopClaim(ctx context.Context, claim execution.CommandStopClaim) (bool, error) {
	if claim.Token == "" {
		return false, errors.New("missing durable stop lease")
	}
	grant, err := r.grants.IssueStop(claim.Owner, claim.WorkloadID, claim.WorkspaceID, claim.AttemptID, time.Now())
	if err != nil {
		return false, err
	}
	headers := metadata.Pairs(trackedGrantHeader, grant)
	req := &workspacev1.StopAttemptCommandRequest{WorkspaceId: claim.WorkspaceID, AttemptId: claim.AttemptID, Namespace: claim.Owner.Namespace}
	var response *workspacev1.StopAttemptCommandResponse
	if r.local != nil {
		response, err = r.local.Stop(metadata.NewIncomingContext(ctx, headers), req)
	} else {
		response, err = r.remote.Stop(metadata.NewOutgoingContext(ctx, headers), req)
	}
	return response.GetConfirmed(), err
}
