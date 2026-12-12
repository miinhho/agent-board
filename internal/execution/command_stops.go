package execution

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	commandStopTimeout       = 5 * time.Second
	commandStopPoll          = 100 * time.Millisecond
	commandStopClockResample = 500 * time.Millisecond
)

var ErrStaleCommandStop = errors.New("command stop lease is no longer current")

// CommandStopClaim leases only an already-recorded stop; it cannot authorize
// stopping a different attempt or submitting a command.
type CommandStopClaim struct {
	Owner                         identity.Actor
	RunID, AttemptID, WorkspaceID string
	WorkloadID                    string
	Token                         string
	TraceContext                  string // Existing Run parent; never authority to stop.
}

func (s *Service) nudgeCommandStop() {
	select {
	case s.stopWake <- struct{}{}:
	default:
	}
}

func (s *Service) commandStopLoop(ctx context.Context) {
	var timer *time.Timer
	for ctx.Err() == nil {
		select {
		case <-s.stopWake:
		default:
		}
		observed := time.Now()
		due, sampled, err := s.store.NextCommandStop(ctx)
		var until time.Time
		switch {
		case err != nil:
			until = time.Now().Add(commandStopPoll)
		case dispatchDue(due, sampled):
			var progressed bool
			progressed, err = s.dispatchCommandStops(ctx)
			if err == nil && progressed {
				continue
			}
			// A peer can hold every visible stop; avoid spinning on its locks.
			until = time.Now().Add(commandStopPoll)
		default:
			if !due.IsZero() {
				until = observed.Add(due.Sub(sampled))
			}
			if !s.config.ExclusiveDispatch {
				until = firstDispatchTime(until, time.Now().Add(commandStopPoll))
			} else if !until.IsZero() {
				// A stored deadline uses wall time; the process timer does not.
				// Resample a known deadline, without probing an empty queue.
				until = firstDispatchTime(until, time.Now().Add(commandStopClockResample))
			}
		}
		if err != nil && ctx.Err() == nil {
			s.config.Logger.Error("reconcile execution command stop", "error", err)
		}

		var tick <-chan time.Time
		if !until.IsZero() {
			if timer == nil {
				timer = time.NewTimer(time.Until(until))
			} else {
				timer.Reset(time.Until(until))
			}
			tick = timer.C
		}
		select {
		case <-ctx.Done():
		case <-s.stopWake:
		case <-tick:
		}
		if tick != nil {
			timer.Stop()
		}
	}
}

func (s *Service) dispatchCommandStops(ctx context.Context) (bool, error) {
	progressed := false
	for range 4 {
		if ctx.Err() != nil {
			break
		}
		claim, err := s.store.ClaimCommandStop(ctx, "", "")
		if err != nil || claim.RunID == "" {
			return progressed, err
		}
		progressed = true
		if _, err := s.performCommandStop(ctx, claim); err != nil && !errors.Is(err, ErrStaleCommandStop) {
			return progressed, err
		}
	}
	return progressed, nil
}

func (s *Service) performCommandStop(ctx context.Context, claim CommandStopClaim) (bool, error) {
	call, cancel := context.WithTimeout(ctx, commandStopTimeout)
	call, span := startAttemptSpan(s.runTraceParent(call, claim.TraceContext), s.config.Tracer, "execution.command.stop", claim.RunID, claim.AttemptID)
	confirmed := false
	if call.Err() == nil {
		accepted, err := s.stopClaim(call, claim)
		confirmed = err == nil && call.Err() == nil && accepted
	}
	cancel()
	settle, done := context.WithTimeout(ctx, time.Second)
	defer done()
	err := s.store.SettleCommandStop(settle, claim, confirmed)
	// The queue must see a committed cooldown or a remaining lease even if
	// a foreground stop's span processor is slow.
	s.nudgeCommandStop()
	switch {
	case err != nil:
		finishAttemptSpan(span, "agent_board.command_stop.outcome", "settlement_failed", true)
	case confirmed:
		finishAttemptSpan(span, "agent_board.command_stop.outcome", "confirmed", false)
	default:
		finishAttemptSpan(span, "agent_board.command_stop.outcome", "pending", false)
	}
	return confirmed && err == nil, err
}
