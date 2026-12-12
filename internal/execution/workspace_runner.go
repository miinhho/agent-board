package execution

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"go.opentelemetry.io/otel/trace"
)

type TrackedWorkspace interface {
	Launch(context.Context, command.TrackedLaunch) (command.TrackedLaunchResult, error)
	Stop(context.Context, command.TrackedStop) (bool, error)
}

type WorkspaceRunner struct {
	Workspace      TrackedWorkspace
	Grants         *auth.TrackedGrant
	Admit          func(context.Context, string, identity.Actor, string) error
	Bearer         func(identity.Actor) string
	ControlAddress string
	Tracer         trace.Tracer
}

func (r WorkspaceRunner) Run(ctx context.Context, in AttemptInput) (outcome Outcome, err error) {
	owner, workspaceID, attempt := in.Run.Owner, in.Spec.WorkspaceID, in.Attempt.ID
	ctx, span := startAttemptSpan(ctx, r.Tracer, "execution.program.run", in.Run.ID, attempt)
	calledWorkspace := false
	if span != nil {
		defer func() { finishProgramSpan(span, calledWorkspace, outcome, err) }()
	}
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
	calledWorkspace = true
	env := commandEnvironment(ctx, in, r.ControlAddress, span != nil)
	result, err := r.Workspace.Launch(ctx, command.TrackedLaunch{
		Target: auth.TrackedTarget{Namespace: owner.Namespace, Workspace: workspaceID, Attempt: attempt}, Grant: grant, Bearer: token, Argv: in.Spec.Argv, Env: env,
	})
	if err != nil {
		return Outcome{}, err
	}
	switch result.Refusal {
	case command.LaunchDenied:
		return notSubmitted(AttemptAdmissionDenied)
	case command.LaunchUnavailable:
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
	return r.Workspace.Stop(ctx, command.TrackedStop{
		Target: auth.TrackedTarget{Namespace: claim.Owner.Namespace, Workspace: claim.WorkspaceID, Attempt: claim.AttemptID}, Grant: grant,
	})
}

func commandEnvironment(ctx context.Context, in AttemptInput, address string, traced bool) map[string]string {
	env := map[string]string{
		"AGENT_BOARD_RUN_ID": in.Run.ID, "AGENT_BOARD_ATTEMPT_ID": in.Attempt.ID,
		"AGENT_BOARD_NAMESPACE": in.Run.Owner.Namespace, "AGENT_BOARD_EXECUTION_ADDRESS": address,
	}
	if traced {
		if parent := tracecontext.Parent(ctx); parent != "" {
			env["TRACEPARENT"] = parent
		}
	}
	return env
}

func finishProgramSpan(span trace.Span, calledWorkspace bool, result Outcome, err error) {
	var outcome string
	var refusal *AttemptNotSubmitted
	switch {
	case errors.As(err, &refusal) && refusal.Reason == AttemptAdmissionDenied:
		outcome = "admission_denied"
	case refusal != nil && refusal.Reason == AttemptAdmissionUnavailable:
		outcome = "admission_unavailable"
	case err != nil && calledWorkspace:
		outcome = "ambiguous"
	case err != nil:
		outcome = "admission_failed"
	case result.ExitCode != 0:
		outcome = "nonzero_exit"
	default:
		outcome = "exited"
	}
	finishAttemptSpan(span, "agent_board.attempt.outcome", outcome, outcome != "exited")
}
