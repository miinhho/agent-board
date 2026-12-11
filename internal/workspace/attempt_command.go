package workspace

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// RunAttempt must call beforeSubmit once, after any read-only preparation
// and immediately before submission, and submit only if it succeeds.
// A handle is assigned by the provider, never supplied by a caller. A
// successful StopCommand must establish that this specific command has exited.
type attemptProvider interface {
	RunAttempt(ctx context.Context, providerID string, command Command, beforeSubmit func() error, started func(handle string) error) (RunResult, error)
	StopCommand(ctx context.Context, providerID, handle string) (bool, error)
}

const stopTimeout = 4 * time.Second

// TrackedCommandNotSubmitted reports an admission refusal before reservation,
// not a provider failure or evidence about an earlier submission.
type TrackedCommandNotSubmitted struct{ cause error }

func (e *TrackedCommandNotSubmitted) Error() string { return e.cause.Error() }
func (e *TrackedCommandNotSubmitted) Unwrap() error { return e.cause }

// RunTracked runs an exact attempt only while check admits it, both before
// provider resolution and at the durable submission fence.
func (s *PolicyService) RunTracked(ctx context.Context, actor identity.Actor, id string, command Command, check func(context.Context) error) (RunResult, error) {
	if command.AttemptID == "" {
		return RunResult{}, ErrInvalidArgument
	}
	record, err := s.commandTarget(ctx, actor, id, command)
	if err != nil {
		return RunResult{}, err
	}
	if _, ok := s.provider.(attemptProvider); !ok || check == nil {
		return RunResult{}, &TrackedCommandNotSubmitted{cause: errors.New("gated tracked Workspace command is unavailable")}
	}
	ctx, cancel := context.WithDeadline(ctx, record.ExpiresAt)
	defer cancel()
	admit := func(ctx context.Context) error {
		if err := check(ctx); err != nil {
			return &TrackedCommandNotSubmitted{cause: err}
		}
		return nil
	}
	if err := admit(ctx); err != nil {
		return RunResult{}, err
	}
	return s.runAttempt(ctx, record, command, admit)
}

func (s *Service) runAttempt(ctx context.Context, record Record, command Command, admit func(context.Context) error) (RunResult, error) {
	id := command.AttemptID
	// Workspace owns the foreground observation. If the RPC goes away before
	// init, the provider may already have started the command. Keep its stream
	// until we can save its handle, observe its exit, or reach the earlier of
	// the Attempt deadline and Workspace expiry (established by Run).
	deadline, _ := ctx.Deadline()
	stream, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	s.observerGate.Lock()
	if err := s.lifetime.Err(); err != nil {
		s.observerGate.Unlock()
		cancel()
		return RunResult{}, err
	}
	type outcome struct {
		result RunResult
		err    error
	}
	done := make(chan outcome, 1)
	s.observers.Go(func() {
		defer cancel()
		stop := context.AfterFunc(s.lifetime, cancel)
		defer stop()
		result, err := s.observeCommand(stream, ctx, cancel, record, command, admit)
		// The foreground exit is authoritative even when a stop-evidence write
		// is slow or fails. Don't turn successful external effects into retries.
		done <- outcome{result, err}
		if err == nil {
			exitCtx, finish := context.WithTimeout(context.WithoutCancel(stream), stopTimeout)
			defer finish()
			if err := s.store.CommandExited(exitCtx, record.ID, id); err != nil {
				slog.WarnContext(exitCtx, "could not persist Workspace command exit", "workspace", record.ID, "attempt", id, "error", err)
			}
		}
	})
	s.observerGate.Unlock()
	select {
	case <-ctx.Done():
		return RunResult{}, ctx.Err()
	case out := <-done:
		return out.result, out.err
	}
}

func (s *Service) observeCommand(stream, caller context.Context, cancel context.CancelFunc, record Record, command Command, admit func(context.Context) error) (RunResult, error) {
	beforeSubmit := func() error {
		if admit != nil {
			if err := admit(caller); err != nil {
				return err
			}
		}
		reserved, err := s.store.ReserveCommand(caller, record.ID, command.AttemptID)
		if err != nil {
			return err
		}
		if !reserved {
			return errors.New("workspace attempt already submitted or stopped")
		}
		return nil
	}
	provider, ok := s.provider.(attemptProvider)
	if !ok {
		stop := context.AfterFunc(caller, cancel)
		defer stop()
		if err := beforeSubmit(); err != nil {
			return RunResult{}, err
		}
		return s.provider.Run(stream, record.ProviderID, command)
	}
	var stopOnDisconnect func() bool
	result, err := provider.RunAttempt(stream, record.ProviderID, command, beforeSubmit, func(handle string) error {
		// A missing handle is not a program failure. Returning an error here
		// would abort the SDK stream before it reports the foreground outcome.
		if handle == "" || stopOnDisconnect != nil {
			return nil
		}
		bindCtx, finish := context.WithTimeout(stream, stopTimeout)
		defer finish()
		stopping, err := s.store.BindCommand(bindCtx, record.ID, command.AttemptID, handle)
		if err != nil {
			return nil
		}
		if stopping {
			_, _ = s.interrupt(bindCtx, record, command.AttemptID, handle)
		}
		stopOnDisconnect = context.AfterFunc(caller, cancel)
		return nil
	})
	if stopOnDisconnect != nil {
		stopOnDisconnect()
	}
	return result, err
}

func (s *Service) StopAttempt(ctx context.Context, actor identity.Actor, workspaceID, attemptID string) (bool, error) {
	record, err := s.lookup(ctx, actor, workspaceID)
	if err != nil {
		return false, err
	}
	if attemptID == "" || !safeText(attemptID) {
		return false, ErrInvalidArgument
	}
	ctx, cancel := context.WithTimeout(ctx, stopTimeout)
	defer cancel()
	handle, exited, err := s.store.StopCommand(ctx, workspaceID, attemptID)
	if err != nil || exited || handle == "" {
		return exited, err
	}
	return s.interrupt(ctx, record, attemptID, handle)
}

func (s *Service) interrupt(ctx context.Context, record Record, attemptID, handle string) (bool, error) {
	provider, ok := s.provider.(attemptProvider)
	if !ok {
		return false, nil
	}
	confirmed, err := provider.StopCommand(ctx, record.ProviderID, handle)
	if err != nil || !confirmed {
		return false, err
	}
	return true, s.store.CommandExited(ctx, record.ID, attemptID)
}
