package execution

import (
	"context"
	"errors"
	"sync"
	"time"
)

// The startup context does not own the lifetime of the consumers.
func (s *Service) Start(ctx context.Context) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	if s.stop != nil {
		return ErrConflict
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	s.stop, s.done = cancel, done
	go func() {
		defer close(done)
		var consumers sync.WaitGroup
		if s.managedInbox != nil || s.config.InboxFor != nil {
			consumers.Go(func() { s.inboxLoop(life) })
		}
		if stopper, ok := s.config.Runner.(ProgramStopper); ok {
			consumers.Go(func() { s.commandStopLoop(life, stopper) })
		}
		s.runLoop(life)
		consumers.Wait()
	}()
	return nil
}

func (s *Service) Stop(ctx context.Context) error {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	if s.stop == nil {
		return nil
	}
	s.stop()
	select {
	case <-s.done:
		s.stop, s.done = nil, nil
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) nudge() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Service) runLoop(ctx context.Context) {
	tick := time.NewTicker(s.config.PollInterval)
	defer tick.Stop()
	// A peer may commit after our last read and exit without nudging this
	// process. Refresh the wake time without taking write locks while idle.
	const peerDiscoveryInterval = 100 * time.Millisecond
	var discovery <-chan time.Time
	if s.config.PollInterval > peerDiscoveryInterval {
		probe := time.NewTicker(peerDiscoveryInterval)
		defer probe.Stop()
		discovery = probe.C
	}
	var readyTimer *time.Timer
	var workers sync.WaitGroup
	defer workers.Wait()
	finished := make(chan string, s.config.MaxConcurrent)
	cancels := make(map[string]context.CancelFunc)
	inFlight := 0
	// The extra local slots let revoked calls unwind without reserving leases.
	callLimit := 2 * s.config.MaxConcurrent
	for ctx.Err() == nil {
		var backoff WakeBackoff
		if err := s.scheduleOccurrences(ctx); err != nil && ctx.Err() == nil {
			backoff.Schedule = true
			s.config.Logger.Error("schedule execution occurrences", "error", err)
		}
		if err := s.store.Reconcile(ctx); err != nil && ctx.Err() == nil {
			backoff.Reconcile = true
			s.config.Logger.Error("reconcile execution", "error", err)
		}
		if len(cancels) > 0 {
			if err := s.cancelRevoked(ctx, cancels); err != nil && ctx.Err() == nil {
				s.config.Logger.Error("check execution attempt leases", "error", err)
			}
		}
		for inFlight < callLimit && ctx.Err() == nil {
			input, err := s.claim(ctx)
			if err != nil && ctx.Err() == nil {
				backoff.Claim = true
				s.config.Logger.Error("claim execution attempt", "error", err)
			}
			if err != nil {
				break
			}
			if input.Attempt.ID == "" {
				break
			}
			id := input.Attempt.ID
			deadline := input.localDeadline
			if deadline.IsZero() {
				deadline = input.Attempt.Deadline
			}
			attemptCtx, cancel := context.WithDeadline(ctx, deadline)
			cancels[id] = cancel
			inFlight++
			workers.Go(func() {
				defer cancel()
				s.runProgram(s.runTraceParent(attemptCtx, input.TraceContext), input.AttemptInput)
				select {
				case finished <- id:
				case <-ctx.Done():
				}
			})
		}
		var scheduled time.Time
		var ready <-chan time.Time
		for {
			next, delay, err := s.nextWake(ctx, inFlight < callLimit, backoff)
			if err != nil && ctx.Err() == nil {
				s.config.Logger.Error("find next execution wake time", "error", err)
			}
			if !next.IsZero() && (scheduled.IsZero() || next.Before(scheduled)) {
				scheduled = next
				if readyTimer == nil {
					readyTimer = time.NewTimer(delay)
				} else {
					readyTimer.Reset(delay)
				}
				ready = readyTimer.C
			}
			select {
			case id := <-finished:
				inFlight--
				delete(cancels, id)
			case <-s.wake:
			case <-ready:
			case <-tick.C:
			case <-ctx.Done():
			case <-discovery:
				continue
			}
			break
		}
		if ready != nil {
			readyTimer.Stop()
		}
	}
}

// Keep database due dates absolute in Store.NextWake, but arm process timers
// using elapsed time from a local monotonic reading, not the host wall clock.
func (s *Service) nextWake(ctx context.Context, canClaim bool, backoff WakeBackoff) (time.Time, time.Duration, error) {
	if store, ok := s.store.(*sqlStore); ok && store.now == nil {
		start := time.Now()
		due, sampled, err := store.nextWake(ctx, s.config.MaxConcurrent, canClaim, backoff)
		if due.IsZero() {
			return due, 0, err
		}
		delay := due.Sub(sampled)
		return start.Add(delay), delay - time.Since(start), err
	}
	due, err := s.store.NextWake(ctx, s.config.MaxConcurrent, canClaim, backoff)
	return due, due.Sub(s.now()), err
}

func (s *Service) runProgram(ctx context.Context, input AttemptInput) {
	if ctx.Err() != nil {
		return
	}
	owner, runID, attemptID := input.Run.Owner, input.Run.ID, input.Attempt.ID
	input.SaveCheckpoint = func(ctx context.Context, payload []byte) error {
		return s.CheckpointAttempt(ctx, owner, runID, attemptID, payload)
	}
	input.PrepareWait = func(ctx context.Context, key string) error {
		return s.PrepareWait(ctx, owner, runID, attemptID, key)
	}
	result, runErr := s.config.Runner.Run(ctx, input)
	if ctx.Err() != nil {
		// A canceled call is not evidence that the external program exited.
		return
	}
	if err := s.finishProgram(ctx, input, result, runErr); err != nil && !errors.Is(err, ErrStaleAttempt) && ctx.Err() == nil {
		s.config.Logger.Error("finish execution attempt", "run", runID, "attempt", attemptID, "error", err)
	}
}

func (s *Service) cancelRevoked(ctx context.Context, cancels map[string]context.CancelFunc) error {
	active, err := s.store.ActiveAttempts(ctx)
	if err != nil {
		return err
	}
	for id, cancel := range cancels {
		if _, ok := active[id]; !ok {
			cancel()
			delete(cancels, id)
		}
	}
	return nil
}

func (s *Service) scheduleOccurrences(ctx context.Context) error {
	var origins runOrigins
	err := s.store.ScheduleOccurrences(ctx, s.captureOrigins(ctx, &origins))
	origins.finish(err)
	return err
}

func (s *Service) finishProgram(ctx context.Context, in AttemptInput, outcome Outcome, runErr error) error {
	parked, err := s.store.CompleteAttempt(ctx, in, outcome, runErr)
	if err == nil {
		s.observeRunTransition("execution.run.park", parked)
	}
	return err
}

func (s *Service) claim(ctx context.Context) (ClaimedAttempt, error) {
	_, tracked := s.config.Runner.(ProgramStopper)
	return s.store.Claim(ctx, s.config.MaxConcurrent, tracked)
}
