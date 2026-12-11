package execution

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	commandStopTimeout = 5 * time.Second
	commandStopPoll    = 100 * time.Millisecond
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

func (s *Service) commandStopLoop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		// Bound each pass; failed or unconfirmed stops go back to a timed queue.
		for range 4 {
			claim, err := s.store.ClaimCommandStop(ctx, "", "")
			if err == nil && claim.RunID == "" {
				break
			}
			if err == nil {
				_, err = s.performCommandStop(ctx, claim)
			}
			if err != nil && !errors.Is(err, ErrStaleCommandStop) {
				if ctx.Err() == nil {
					s.config.Logger.Error("reconcile execution command stop", "error", err)
				}
				break
			}
		}
		timer.Reset(commandStopPoll)
	}
}

func (s *Service) performCommandStop(ctx context.Context, claim CommandStopClaim) (bool, error) {
	call, cancel := context.WithTimeout(ctx, commandStopTimeout)
	call, span := startAttemptSpan(s.runTraceParent(call, claim.TraceContext), s.config.Tracer, "execution.command.stop", claim.RunID, claim.AttemptID)
	confirmed, err := s.stopClaim(call, claim)
	cancel()
	confirmed = err == nil && confirmed
	settle, done := context.WithTimeout(ctx, time.Second)
	defer done()
	err = s.store.SettleCommandStop(settle, claim, confirmed)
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
