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
		if s.stopClaim != nil {
			consumers.Go(func() { s.commandStopLoop(life) })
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
	probe := min(s.config.PollInterval, 100*time.Millisecond)
	var timer *time.Timer
	var workers sync.WaitGroup
	defer workers.Wait()
	finished := make(chan string, s.config.MaxConcurrent)
	cancels := make(map[string]context.CancelFunc)
	inFlight := 0
	// The extra local slots let revoked calls unwind without reserving leases.
	callLimit := 2 * s.config.MaxConcurrent
	complete := func(id string) {
		inFlight--
		delete(cancels, id)
	}
	var retry dispatchRetry
	var nextRevocation time.Time
	onCue := func() {
		retry.claim = dispatchRetryAt{}
		nextRevocation = time.Time{}
	}
	refreshRevocations := func(reconciled bool) {
		if len(cancels) == 0 || ctx.Err() != nil {
			return
		}
		if now := time.Now(); reconciled || !now.Before(nextRevocation) {
			nextRevocation = now.Add(probe)
			if err := s.cancelRevoked(ctx, cancels); err != nil && ctx.Err() == nil {
				s.config.Logger.Error("check execution attempt leases", "error", err)
			}
		}
	}
	wait := func(until time.Time) {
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
		case id := <-finished:
			complete(id)
		case <-s.wake:
			onCue()
		case <-tick:
		case <-ctx.Done():
		}
		if tick != nil {
			timer.Stop()
		}
	}

	for ctx.Err() == nil {
		for range len(finished) {
			complete(<-finished)
		}
		select {
		case <-s.wake:
			onCue()
		default:
		}
		canClaim := inFlight < callLimit
		observed := time.Now()
		retry.clearElapsed(observed)
		wake, err := s.store.DiscoverDispatch(ctx, s.config.MaxConcurrent, canClaim, retry.backoff())
		if err != nil {
			refreshRevocations(false)
			if ctx.Err() == nil {
				s.config.Logger.Error("discover execution dispatch", "error", err)
				wait(time.Now().Add(probe))
			}
			continue
		}

		maintained := false
		if dispatchDue(wake.Schedule, wake.Sampled) && ctx.Err() == nil {
			maintained = true
			if err := s.scheduleOccurrences(ctx, retry.schedule.through); err != nil && ctx.Err() == nil {
				retry.schedule = dispatchRetryAt{until: time.Now().Add(probe), through: wake.Sampled}
				s.config.Logger.Error("schedule execution occurrences", "error", err)
			}
		}
		reconcile := dispatchDue(wake.Reconcile, wake.Sampled) && ctx.Err() == nil
		if reconcile {
			maintained = true
			if err := s.store.Reconcile(ctx, retry.reconcile.through); err == nil {
				s.nudgeCommandStop()
			} else if ctx.Err() == nil {
				retry.reconcile = dispatchRetryAt{until: time.Now().Add(probe), through: wake.Sampled}
				s.config.Logger.Error("reconcile execution", "error", err)
			}
		}
		refreshRevocations(reconcile)
		// A recurrence can enqueue a Run, and expiry can free a lease. Refresh
		// claims between bounded maintenance passes, including partial success.
		if maintained && canClaim && ctx.Err() == nil {
			updated, err := s.store.DiscoverDispatch(ctx, s.config.MaxConcurrent, true, retry.backoff())
			if err == nil {
				wake = updated
			} else if ctx.Err() == nil {
				// Keep a known eligible claim. The transaction still checks
				// capacity, readiness and the exclusive deadline.
				s.config.Logger.Error("discover execution dispatch after maintenance", "error", err)
			}
		}
		if canClaim && dispatchDue(wake.Claim, wake.Sampled) && ctx.Err() == nil {
			input, err := s.claim(ctx, retry.claim.through)
			if err != nil && ctx.Err() == nil {
				s.config.Logger.Error("claim execution attempt", "error", err)
			}
			if err != nil {
				retry.claim = dispatchRetryAt{until: time.Now().Add(probe), through: wake.Sampled}
				continue
			}
			if input.Attempt.ID == "" {
				// A peer can win between discovery and the write. Rediscover
				// without suppressing the next Run's claim window.
				continue
			}
			id := input.Attempt.ID
			deadline := input.LocalDeadline
			if deadline.IsZero() {
				deadline = input.Attempt.Deadline
			}
			attemptCtx, cancel := context.WithDeadline(ctx, deadline)
			cancels[id] = cancel
			inFlight++
			workers.Go(func() {
				parked := s.runProgram(s.runTraceParent(attemptCtx, input.TraceContext), input.AttemptInput)
				cancel()
				// Release the runner slot before observation; Stop still joins this goroutine.
				select {
				case finished <- id:
				case <-ctx.Done():
				}
				s.observeRunTransition("execution.run.park", parked)
			})
			continue
		}
		if maintained {
			continue
		}

		// Keep peer discovery bounded and resample clocks while a known
		// deadline or a locally active lease can still move.
		next := wake.localTimer(observed)
		if !s.config.ExclusiveDispatch || !next.IsZero() {
			next = firstDispatchTime(next, observed.Add(probe))
		}
		if len(cancels) != 0 {
			next = firstDispatchTime(next, nextRevocation)
		}
		wait(firstDispatchTime(next, retry.schedule.until, retry.reconcile.until, retry.claim.until))
	}
}

type dispatchRetryAt struct {
	until, through time.Time
}

type dispatchRetry struct {
	schedule, reconcile, claim dispatchRetryAt
}

func (r *dispatchRetry) clearElapsed(now time.Time) {
	for _, retry := range []*dispatchRetryAt{&r.schedule, &r.reconcile, &r.claim} {
		if dispatchDue(retry.until, now) {
			*retry = dispatchRetryAt{}
		}
	}
}

func (r dispatchRetry) backoff() WakeBackoff {
	return WakeBackoff{Schedule: r.schedule.through, Reconcile: r.reconcile.through, Claim: r.claim.through}
}

func dispatchDue(at, now time.Time) bool {
	return !at.IsZero() && !at.After(now)
}

// Convert store times to a process timer using elapsed monotonic time, not
// the difference between the store and host wall clocks.
func (w DispatchWake) localTimer(observed time.Time) time.Time {
	if next := w.Next(); !next.IsZero() {
		return observed.Add(next.Sub(w.Sampled))
	}
	return time.Time{}
}

func (s *Service) runProgram(ctx context.Context, input AttemptInput) RunTrace {
	if ctx.Err() != nil {
		return RunTrace{}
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
		return RunTrace{}
	}
	parked, err := s.store.CompleteAttempt(ctx, input, result, runErr)
	if err != nil {
		if !errors.Is(err, ErrStaleAttempt) && ctx.Err() == nil {
			s.config.Logger.Error("finish execution attempt", "run", runID, "attempt", attemptID, "error", err)
		}
		return RunTrace{}
	}
	return parked
}

func (s *Service) cancelRevoked(ctx context.Context, cancels map[string]context.CancelFunc) error {
	ids := make([]string, 0, len(cancels))
	for id := range cancels {
		ids = append(ids, id)
	}
	active, err := s.store.ActiveAttempts(ctx, ids)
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

func (s *Service) scheduleOccurrences(ctx context.Context, after time.Time) error {
	var origins runOrigins
	err := s.store.ScheduleOccurrences(ctx, s.captureOrigins(ctx, &origins), after)
	origins.finish(err)
	return err
}

func (s *Service) claim(ctx context.Context, after time.Time) (ClaimedAttempt, error) {
	return s.store.Claim(ctx, s.config.MaxConcurrent, s.stopClaim != nil, after)
}
