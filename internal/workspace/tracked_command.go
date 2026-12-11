package workspace

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrTrackedAdmissionDenied      = errors.New("tracked launch admission denied")
	ErrTrackedAdmissionUnavailable = errors.New("tracked launch admission unavailable")
)

// TrackedCommands verifies Execution's exact-target delegation. The transport
// must authenticate the Execution peer before invoking these operations.
type TrackedCommands struct {
	Service *PolicyService
	Grants  *auth.TrackedGrant
	Admit   func(ctx context.Context, token string, owner identity.Actor, workload string) error
}

// NewTrackedCommands binds exact-target grants to the current Access decision.
func NewTrackedCommands(service *PolicyService, grants *auth.TrackedGrant, authority string, source access.ExecutionPairSource) *TrackedCommands {
	return &TrackedCommands{Service: service, Grants: grants, Admit: func(ctx context.Context, token string, owner identity.Actor, workload string) error {
		err := access.ReadExecutionPair(ctx, source, authority, token, owner, workload)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch {
		case err == nil:
			return nil
		case errors.Is(err, access.ErrUnauthenticated), errors.Is(err, access.ErrPermissionDenied), errors.Is(err, access.ErrInvalidArgument):
			return ErrTrackedAdmissionDenied
		default:
			return ErrTrackedAdmissionUnavailable
		}
	}}
}

type TrackedLaunch struct {
	Target auth.TrackedTarget
	Grant  string
	Bearer string
	Argv   []string
	Env    map[string]string
}

type TrackedStop struct {
	Target auth.TrackedTarget
	Grant  string
}

type LaunchRefusal uint8

const (
	LaunchAllowed LaunchRefusal = iota
	LaunchDenied
	LaunchUnavailable
)

// TrackedLaunchResult distinguishes a known refusal before reservation from
// errors that tell the caller nothing about whether the provider ran.
type TrackedLaunchResult struct {
	RunResult
	Refusal LaunchRefusal
}

func (c *TrackedCommands) Launch(ctx context.Context, launch TrackedLaunch) (TrackedLaunchResult, error) {
	owner, workload, err := c.Grants.VerifyRun(launch.Grant, launch.Target, time.Now())
	if err != nil {
		return TrackedLaunchResult{}, err
	}
	if launch.Bearer == "" {
		return TrackedLaunchResult{}, ErrUnauthorized
	}
	result, err := c.Service.RunTracked(ctx, owner, launch.Target.Workspace, Command{
		AttemptID: launch.Target.Attempt, Argv: launch.Argv, Env: launch.Env,
	}, func(call context.Context) error {
		return c.Admit(call, launch.Bearer, owner, workload)
	})
	var refused *TrackedCommandNotSubmitted
	if errors.As(err, &refused) {
		switch {
		case errors.Is(refused, ErrTrackedAdmissionDenied):
			return TrackedLaunchResult{Refusal: LaunchDenied}, nil
		case errors.Is(refused, ErrTrackedAdmissionUnavailable):
			return TrackedLaunchResult{Refusal: LaunchUnavailable}, nil
		default:
			return TrackedLaunchResult{}, ErrTrackedAdmissionUnavailable
		}
	}
	return TrackedLaunchResult{RunResult: result}, err
}

func (c *TrackedCommands) Stop(ctx context.Context, stop TrackedStop) (bool, error) {
	owner, err := c.Grants.VerifyStop(stop.Grant, stop.Target, time.Now())
	if err != nil {
		return false, err
	}
	return c.Service.StopAttempt(ctx, owner, stop.Target.Workspace, stop.Target.Attempt)
}
