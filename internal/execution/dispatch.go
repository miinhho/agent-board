package execution

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riversqlite"
)

type dispatchArgs struct {
	RunID string `json:"run_id"`
	ID    string `json:"dispatch_id"`
}

func (dispatchArgs) Kind() string { return dispatchQueue }

type dispatchWorker struct {
	river.WorkerDefaults[dispatchArgs]
	service *Service
}

func (w *dispatchWorker) Work(ctx context.Context, job *river.Job[dispatchArgs]) error {
	s := w.service
	if err := s.write(ctx, func(tx *sql.Tx) error {
		if err := s.acceptDispatch(ctx, tx, job.Args); err != nil {
			return err
		}
		_, err := river.JobCompleteTx[*riversqlite.Driver](ctx, tx, job)
		return err
	}); err != nil {
		return err
	}
	s.nudge()
	return nil
}

func (s *Service) acceptDispatch(ctx context.Context, tx *sql.Tx, args dispatchArgs) error {
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET dispatch_until = 0 WHERE id = ? AND status = 'queued' AND dispatch_id = ? AND dispatch_until > ?`,
		args.RunID, args.ID, micros(s.now()))
	return err
}

func (s *Service) enqueue(ctx context.Context, tx *sql.Tx, runID string, now, due time.Time) error {
	args := dispatchArgs{RunID: runID, ID: rand.Text()}
	until := due
	if now.After(until) {
		until = now
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET dispatch_id = ?, dispatch_until = ? WHERE id = ?`,
		args.ID, micros(until.Add(s.config.DispatchTimeout)), runID); err != nil {
		return err
	}
	// Deliver eligibility now; SQLite owns when the Run can actually be claimed.
	_, err := s.queue.InsertTx(ctx, tx, args, &river.InsertOpts{Queue: dispatchQueue, MaxAttempts: 1})
	return err
}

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
	cancelStartup := context.AfterFunc(ctx, cancel)
	err := s.queue.Start(life)
	cancelStartup()
	if err != nil {
		cancel()
		return err
	}
	done := make(chan struct{})
	s.stop, s.done = cancel, done
	go func() {
		defer close(done)
		var inbox sync.WaitGroup
		if s.config.InboxFor != nil {
			inbox.Go(func() { s.inboxLoop(life) })
		}
		s.runLoop(life)
		inbox.Wait()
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
	if err := s.queue.StopAndCancel(ctx); err != nil {
		return err
	}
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
	var readyTimer *time.Timer
	var workers sync.WaitGroup
	defer workers.Wait()
	finished := make(chan string, s.config.MaxConcurrent)
	cancels := make(map[string]context.CancelFunc)
	inFlight := 0
	// The extra local slots let revoked calls unwind without reserving leases.
	callLimit := 2 * s.config.MaxConcurrent
	for ctx.Err() == nil {
		var backoff wakeBackoff
		if err := s.scheduleOccurrences(ctx); err != nil && ctx.Err() == nil {
			backoff.schedule = true
			s.config.Logger.Error("schedule execution occurrences", "error", err)
		}
		if err := s.reconcile(ctx); err != nil && ctx.Err() == nil {
			backoff.reconcile = true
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
				backoff.claim = true
				s.config.Logger.Error("claim execution attempt", "error", err)
			}
			if err != nil {
				break
			}
			if input.Attempt.ID == "" {
				break
			}
			id := input.Attempt.ID
			attemptCtx, cancel := context.WithDeadline(ctx, input.Attempt.Deadline)
			cancels[id] = cancel
			inFlight++
			workers.Go(func() {
				defer cancel()
				s.runProgram(s.runTraceParent(attemptCtx, input.traceContext), input.AttemptInput)
				select {
				case finished <- id:
				case <-ctx.Done():
				}
			})
		}
		var ready <-chan time.Time
		next, err := s.nextWake(ctx, inFlight < callLimit, backoff)
		if err != nil && ctx.Err() == nil {
			s.config.Logger.Error("find next execution wake time", "error", err)
		}
		if !next.IsZero() {
			delay := next.Sub(s.now())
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
		}
		if ready != nil {
			readyTimer.Stop()
		}
	}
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
	rows, err := s.db.QueryContext(ctx, `SELECT active_attempt FROM execution_runs WHERE status = 'running'`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	active := make(map[string]struct{}, len(cancels))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		active[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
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

const runnable = ` WHERE r.status = 'queued' AND r.dispatch_until = 0 AND r.deadline > max(r.ready_at, ?)
	AND (SELECT count(*) FROM execution_runs WHERE status = 'running') < ?`

type wakeBackoff struct {
	schedule, reconcile, claim bool
}

func (s *Service) nextWake(ctx context.Context, canClaim bool, backoff wakeBackoff) (time.Time, error) {
	now := micros(s.now())
	// Successful passes may leave a bounded backlog ready to run now.
	// Only suppress overdue wakes for a failed pass, not its future wakes
	// or work from the other passes.
	after := func(failed bool) int64 {
		if failed {
			return now
		}
		return math.MinInt64
	}
	expiriesAfter := after(backoff.reconcile)
	var due sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT min(at) FROM (
			SELECT (SELECT next_at FROM execution_tasks WHERE next_at <> 0 AND next_at > ? ORDER BY next_at LIMIT 1) AS at
			UNION ALL
			SELECT (SELECT r.ready_at FROM execution_runs r`+runnable+` AND r.ready_at > ? ORDER BY r.ready_at LIMIT 1) WHERE ?
			UNION ALL
			SELECT (SELECT deadline FROM execution_runs WHERE status IN ('queued', 'running', 'waiting') AND deadline > ? ORDER BY deadline LIMIT 1)
			UNION ALL
			SELECT (SELECT attempt_ends FROM execution_runs WHERE status = 'running' AND attempt_ends > ? ORDER BY attempt_ends LIMIT 1)
			UNION ALL
			SELECT (SELECT dispatch_until FROM execution_runs WHERE status = 'queued' AND dispatch_until <> 0 AND dispatch_until > ? ORDER BY dispatch_until LIMIT 1)
		)`, after(backoff.schedule), now, s.config.MaxConcurrent, after(backoff.claim), canClaim,
		expiriesAfter, expiriesAfter, expiriesAfter).Scan(&due)
	return instant(due.Int64), err
}

type claimedAttempt struct {
	AttemptInput
	traceContext string
}

func (s *Service) claim(ctx context.Context) (claimedAttempt, error) {
	var input claimedAttempt
	err := s.write(ctx, func(tx *sql.Tx) error {
		now := clockTime(s.now())
		r, err := scanRun(tx.QueryRowContext(ctx, runView+runnable+` AND r.ready_at <= ? ORDER BY r.ready_at, r.id LIMIT 1`,
			micros(now), s.config.MaxConcurrent, micros(now)))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		task, err := ownerTask(ctx, tx, r.Owner, r.TaskID)
		if err != nil {
			return err
		}
		end := clockTime(now.Add(task.Spec.AttemptTimeout))
		if r.Deadline.Before(end) {
			end = r.Deadline
		}
		a := Attempt{ID: rand.Text(), RunID: r.ID, Number: r.AttemptCount + 1, Status: AttemptRunning, StartedAt: now, Deadline: end}
		if _, err := tx.ExecContext(ctx, `INSERT INTO execution_attempts (id, run_id, number, status, started_at, deadline) VALUES (?, ?, ?, ?, ?, ?)`,
			a.ID, r.ID, a.Number, a.Status, micros(now), micros(end)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'running', active_attempt = ?, attempt_ends = ?, attempt_count = ?, dispatch_id = '', exit_code = NULL, error = '' WHERE id = ?`,
			a.ID, micros(end), a.Number, r.ID); err != nil {
			return err
		}
		r.Status, r.ActiveAttemptID, r.AttemptCount, r.ExitCode, r.Error = RunRunning, a.ID, a.Number, nil, ""
		input = claimedAttempt{AttemptInput: AttemptInput{Run: r.Run, Attempt: a, Spec: task.Spec}, traceContext: r.traceContext}
		return nil
	})
	return input, err
}

func (s *Service) reconcile(ctx context.Context) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		now := clockTime(s.now())
		runs, err := overdueRuns(ctx, tx, micros(now))
		if err != nil {
			return err
		}
		for _, r := range runs {
			if !now.Before(r.Deadline) {
				if err := expireRun(ctx, tx, r, now); err != nil {
					return err
				}
				continue
			}
			reason := "dispatch expired"
			if r.Status == RunRunning {
				reason = "attempt lease expired"
				if err := finishAttempt(ctx, tx, r.ActiveAttemptID, AttemptExpired, now, nil, reason); err != nil {
					return err
				}
			}
			task, err := ownerTask(ctx, tx, r.Owner, r.TaskID)
			if err != nil {
				return err
			}
			if err := s.failure(ctx, tx, r, task.Spec, now, nil, reason); err != nil {
				return err
			}
		}
		return nil
	})
}

func overdueRuns(ctx context.Context, tx *sql.Tx, now int64) ([]storedRun, error) {
	rows, err := tx.QueryContext(ctx, runView+` WHERE (r.status IN ('queued', 'running', 'waiting') AND r.deadline <= ?)
		OR (r.status = 'running' AND r.attempt_ends <= ?)
		OR (r.status = 'queued' AND r.dispatch_until <> 0 AND r.dispatch_until <= ?)
		ORDER BY r.deadline, r.id LIMIT 32`, now, now, now)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var runs []storedRun
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

func (s *Service) scheduleOccurrences(ctx context.Context) error {
	var origins []originSpan
	err := s.write(ctx, func(tx *sql.Tx) error {
		now := clockTime(s.now())
		rows, err := tx.QueryContext(ctx, `SELECT id, next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= ? ORDER BY next_at, id LIMIT 32`, micros(now))
		if err != nil {
			return err
		}
		type occurrence struct {
			id  string
			due int64
		}
		var occurrences []occurrence
		for rows.Next() {
			var row occurrence
			if err := rows.Scan(&row.id, &row.due); err != nil {
				_ = rows.Close()
				return err
			}
			occurrences = append(occurrences, row)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		for _, occurrence := range occurrences {
			task, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM execution_tasks WHERE id = ?`, occurrence.id))
			if err != nil {
				return err
			}
			slot, next, err := recurrenceSlots(task.Spec.Schedule, instant(occurrence.due), now, task.Spec.RunTimeout)
			if err != nil {
				return err
			}
			_, origin, err := s.createRun(ctx, tx, task, "recurring", strconv.FormatInt(micros(slot), 10), nil, now, slot)
			if origin.span != nil {
				origins = append(origins, origin)
			}
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE execution_tasks SET next_at = ? WHERE id = ?`, micros(next), task.ID); err != nil {
				return err
			}
		}
		return nil
	})
	for _, origin := range origins {
		origin.finish(err)
	}
	return err
}
