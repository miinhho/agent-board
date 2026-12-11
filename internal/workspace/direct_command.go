package workspace

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var ErrDirectCommandUnavailable = errors.New("gated direct Workspace command is unavailable")

// DirectCommandNotSubmitted reports a refusal before submit, never a provider
// error after the gate allowed dispatch.
type DirectCommandNotSubmitted struct{ cause error }

func (e *DirectCommandNotSubmitted) Error() string { return e.cause.Error() }
func (e *DirectCommandNotSubmitted) Unwrap() error { return e.cause }

type directCommandProvider interface {
	// Read-only preparation may precede the check. There is no submit or
	// retry if the check refuses, and no re-resolution after it succeeds.
	RunDirect(ctx context.Context, providerID string, command Command, beforeSubmit func() error) (RunResult, error)
}

func (s *PolicyService) RunDirect(ctx context.Context, actor identity.Actor, id string, command Command, check func(context.Context) error) (RunResult, error) {
	if command.AttemptID != "" {
		return RunResult{}, ErrInvalidArgument
	}
	record, err := s.commandTarget(ctx, actor, id, command)
	if err != nil {
		return RunResult{}, err
	}
	provider, ok := s.provider.(directCommandProvider)
	if !ok || check == nil {
		return RunResult{}, &DirectCommandNotSubmitted{cause: ErrDirectCommandUnavailable}
	}
	ctx, cancel := context.WithDeadline(ctx, record.ExpiresAt)
	defer cancel()
	return provider.RunDirect(ctx, record.ProviderID, command, func() error {
		if err := check(ctx); err != nil {
			return &DirectCommandNotSubmitted{cause: err}
		}
		return nil
	})
}
