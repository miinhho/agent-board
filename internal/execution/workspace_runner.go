package execution

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type TrackedWorkspace interface {
	Launch(context.Context, workspace.TrackedLaunch) (workspace.TrackedLaunchResult, error)
	Stop(context.Context, workspace.TrackedStop) (bool, error)
}

type WorkspaceRunner struct {
	Workspace      TrackedWorkspace
	Grants         *auth.TrackedGrant
	Admit          func(context.Context, string, identity.Actor, string) error
	Bearer         func(identity.Actor) string
	ControlAddress string
	Tracer         trace.Tracer
}

func (r WorkspaceRunner) Run(ctx context.Context, in AttemptInput) (Outcome, error) {
	owner, workspaceID, attempt := in.Run.Owner, in.Spec.WorkspaceID, in.Attempt.ID
	notSubmitted := func(reason AttemptReason) (Outcome, error) {
		return Outcome{}, &AttemptNotSubmitted{Owner: owner, RunID: in.Run.ID, WorkspaceID: workspaceID, AttemptID: attempt, Reason: reason}
	}
	token := r.Bearer(identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: in.WorkloadID}})
	if token == "" {
		return notSubmitted(AttemptAdmissionDenied)
	}
	if err := r.Admit(ctx, token, owner, in.WorkloadID); err != nil {
		switch {
		case errors.Is(err, ErrUnauthorized):
			return notSubmitted(AttemptAdmissionDenied)
		case errors.Is(err, ErrAssignmentAuthorityUnavailable):
			return notSubmitted(AttemptAdmissionUnavailable)
		default:
			return Outcome{}, err
		}
	}
	grant, err := r.Grants.IssueRun(owner, in.WorkloadID, workspaceID, attempt, time.Now())
	if err != nil {
		return notSubmitted(AttemptAdmissionUnavailable)
	}
	env := commandEnvironment(in, r.ControlAddress)
	if r.Tracer != nil {
		var span trace.Span
		ctx, span = startProgramSpan(ctx, r.Tracer, in, env)
		defer span.End()
	}
	result, err := r.Workspace.Launch(ctx, workspace.TrackedLaunch{
		Target: auth.TrackedTarget{Namespace: owner.Namespace, Workspace: workspaceID, Attempt: attempt}, Grant: grant, Bearer: token, Argv: in.Spec.Argv, Env: env,
	})
	if err != nil {
		return Outcome{}, err
	}
	switch result.Refusal {
	case workspace.LaunchDenied:
		return notSubmitted(AttemptAdmissionDenied)
	case workspace.LaunchUnavailable:
		return notSubmitted(AttemptAdmissionUnavailable)
	default:
		return Outcome{ExitCode: result.ExitCode}, nil
	}
}

func (r WorkspaceRunner) StopClaim(ctx context.Context, claim CommandStopClaim) (bool, error) {
	if claim.Token == "" {
		return false, errors.New("missing durable stop lease")
	}
	grant, err := r.Grants.IssueStop(claim.Owner, claim.WorkloadID, claim.WorkspaceID, claim.AttemptID, time.Now())
	if err != nil {
		return false, err
	}
	return r.Workspace.Stop(ctx, workspace.TrackedStop{
		Target: auth.TrackedTarget{Namespace: claim.Owner.Namespace, Workspace: claim.WorkspaceID, Attempt: claim.AttemptID}, Grant: grant,
	})
}

type WorkspaceCommands interface {
	Run(context.Context, identity.Actor, string, workspace.Command) (workspace.RunResult, error)
	StopAttempt(context.Context, identity.Actor, string, string) (bool, error)
}

// ConfiguredWorkspaceRunner retains the configured roles' attempt contract.
type ConfiguredWorkspaceRunner struct {
	Workspace      WorkspaceCommands
	ControlAddress string
	Tracer         trace.Tracer
}

func (r ConfiguredWorkspaceRunner) Run(ctx context.Context, in AttemptInput) (Outcome, error) {
	env := commandEnvironment(in, r.ControlAddress)
	if r.Tracer != nil {
		var span trace.Span
		ctx, span = startProgramSpan(ctx, r.Tracer, in, env)
		defer span.End()
	}
	result, err := r.Workspace.Run(ctx, in.Run.Owner, in.Spec.WorkspaceID, workspace.Command{AttemptID: in.Attempt.ID, Argv: in.Spec.Argv, Env: env})
	return Outcome{ExitCode: result.ExitCode}, err
}

func (r ConfiguredWorkspaceRunner) StopAttempt(ctx context.Context, owner identity.Actor, workspaceID, attemptID string) (bool, error) {
	return r.Workspace.StopAttempt(ctx, owner, workspaceID, attemptID)
}

type commandTraceEnv map[string]string

func (e commandTraceEnv) Get(key string) string { return e[strings.ToUpper(key)] }
func (e commandTraceEnv) Set(key, value string) { e[strings.ToUpper(key)] = value }
func (e commandTraceEnv) Keys() []string        { return propagation.MapCarrier(e).Keys() }

func commandEnvironment(in AttemptInput, address string) map[string]string {
	return map[string]string{
		"AGENT_BOARD_RUN_ID": in.Run.ID, "AGENT_BOARD_ATTEMPT_ID": in.Attempt.ID,
		"AGENT_BOARD_NAMESPACE": in.Run.Owner.Namespace, "AGENT_BOARD_EXECUTION_ADDRESS": address,
	}
}

func startProgramSpan(ctx context.Context, tracer trace.Tracer, in AttemptInput, env map[string]string) (context.Context, trace.Span) {
	ctx, span := tracer.Start(ctx, "execution.program.run", trace.WithAttributes(
		attribute.String("agent_board.run.id", in.Run.ID),
		attribute.String("agent_board.attempt.id", in.Attempt.ID),
	))
	propagation.TraceContext{}.Inject(ctx, commandTraceEnv(env))
	return ctx, span
}
