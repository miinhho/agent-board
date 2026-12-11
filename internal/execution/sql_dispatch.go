package execution

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"math"
	"strconv"
	"time"
)

func (s *sqlStore) ActiveAttempts(ctx context.Context) (map[string]struct{}, error) {
	rows, err := s.QueryContext(ctx, `SELECT active_attempt FROM execution_runs WHERE status = 'running'`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	active := make(map[string]struct{})
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		active[id] = struct{}{}
	}
	return active, rows.Err()
}

const runnable = ` WHERE r.status = 'queued' AND r.deadline > r.ready_at AND r.deadline > ?
	AND (SELECT count(*) FROM execution_runs WHERE status = 'running') < ?`

type WakeBackoff struct {
	Schedule, Reconcile, Claim bool
}

func (s *sqlStore) NextWake(ctx context.Context, capacity int, canClaim bool, backoff WakeBackoff) (time.Time, error) {
	due, _, err := s.nextWake(ctx, capacity, canClaim, backoff)
	return due, err
}

func (s *sqlStore) nextWake(ctx context.Context, capacity int, canClaim bool, backoff WakeBackoff) (time.Time, time.Time, error) {
	sampled, err := s.currentTime(ctx, s.queries)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	now := micros(sampled)
	// Successful passes may leave a bounded backlog ready to run now.
	// Only suppress overdue wakes for a failed pass, not its future wakes
	// or work from the other passes.
	after := func(failed bool) int64 {
		if failed {
			return now
		}
		return math.MinInt64
	}
	find := func(query string, scheduleAfter, claimAfter, expiryAfter, through int64) (sql.NullInt64, error) {
		var due sql.NullInt64
		err := s.QueryRowContext(ctx, query, scheduleAfter, through, now, capacity, claimAfter, through,
			canClaim, expiryAfter, through, expiryAfter, through).Scan(&due)
		return due, err
	}
	schedule, claim, expiry := after(backoff.Schedule), after(backoff.Claim), after(backoff.Reconcile)
	due, err := find(visibleWake, schedule, claim, expiry, math.MaxInt64)
	if err != nil || s.driver == "" || !due.Valid || due.Int64 > now {
		return instant(due.Int64), sampled, err
	}
	// Only currently eligible work has to be lockable. A peer holding a future
	// timer now can release it before its due time.
	due, err = find(availableWake, schedule, claim, expiry, now)
	if err != nil || due.Valid {
		return instant(due.Int64), sampled, err
	}
	due, err = find(visibleWake, now, now, now, math.MaxInt64)
	if err != nil {
		return time.Time{}, sampled, err
	}
	latest, err := s.currentTime(ctx, s.queries)
	if err != nil {
		return time.Time{}, sampled, err
	}
	retry := latest.Add(lockedWorkRetry)
	if !due.Valid || due.Int64 > micros(retry) {
		return retry, sampled, nil
	}
	return instant(due.Int64), sampled, nil
}

const lockedWorkRetry = 50 * time.Millisecond

var visibleWake = nextWakeQuery("")
var availableWake = nextWakeQuery(" FOR UPDATE SKIP LOCKED")

func nextWakeQuery(lock string) string {
	return `
		SELECT min(wake_at) FROM (
			SELECT (SELECT next_at FROM execution_tasks WHERE next_at <> 0 AND next_at > ? AND next_at <= ? ORDER BY next_at LIMIT 1` + lock + `) AS wake_at
			UNION ALL
			SELECT (SELECT r.ready_at FROM execution_runs r` + runnable + ` AND r.ready_at > ? AND r.ready_at <= ? ORDER BY r.ready_at LIMIT 1` + lock + `) WHERE ?
			UNION ALL
			SELECT (SELECT deadline FROM execution_runs WHERE status IN ('queued', 'running', 'waiting') AND deadline > ? AND deadline <= ? ORDER BY deadline LIMIT 1` + lock + `)
			UNION ALL
			SELECT (SELECT attempt_ends FROM execution_runs WHERE status = 'running' AND attempt_ends > ? AND attempt_ends <= ? ORDER BY attempt_ends LIMIT 1` + lock + `)
		) wakes`
}

type ClaimedAttempt struct {
	AttemptInput
	TraceContext  string
	localDeadline time.Time // Monotonic deadline for a lease granted by the database.
}

func (s *sqlStore) Claim(ctx context.Context, capacity int, commandTracked bool) (ClaimedAttempt, error) {
	var input ClaimedAttempt
	err := s.write(ctx, func(tx queries) error {
		// Only claims increase active leases. Serialize that capacity decision across workers.
		if tx.driver != "" {
			var slot int
			if err := tx.QueryRowContext(ctx, `SELECT id FROM execution_capacity WHERE id=1 FOR UPDATE`).Scan(&slot); err != nil {
				return err
			}
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		r, err := scanRun(tx.QueryRowContext(ctx, runView+runnable+` AND r.ready_at <= ? ORDER BY r.ready_at, r.id LIMIT 1`+tx.lock("r", true),
			micros(now), capacity, micros(now)))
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
		workload, err := s.runWorkload(ctx, tx, r.ID)
		if err != nil {
			return err
		}
		var sampledAt time.Time
		if tx.driver != "" {
			// Start the lease only after both locks and recheck the window:
			// the wall clock can move in either direction during selection.
			if s.now == nil {
				sampledAt = time.Now()
			}
			now, err = s.currentTime(ctx, tx)
			if err != nil {
				return err
			}
			if now.Before(r.ReadyAt) || !now.Before(r.Deadline) {
				return nil
			}
		}
		end := clockTime(now.Add(task.Spec.AttemptTimeout))
		if r.Deadline.Before(end) {
			end = r.Deadline
		}
		a := Attempt{ID: rand.Text(), RunID: r.ID, Number: r.AttemptCount + 1, Status: AttemptRunning, StartedAt: now, Deadline: end}
		if _, err := tx.ExecContext(ctx, `INSERT INTO execution_attempts (id, run_id, number, status, started_at, deadline, command_tracked) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			tx.value(a.ID), tx.value(r.ID), a.Number, a.Status, micros(now), micros(end), commandTracked); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'running', active_attempt = ?, attempt_ends = ?, attempt_count = ?, exit_code = NULL, error = '' WHERE id = ?`,
			tx.value(a.ID), micros(end), a.Number, tx.value(r.ID)); err != nil {
			return err
		}
		r.Status, r.ActiveAttemptID, r.AttemptCount, r.ExitCode, r.Error = RunRunning, a.ID, a.Number, nil, ""
		input = ClaimedAttempt{AttemptInput: AttemptInput{Run: r.Run, Attempt: a, Spec: task.Spec, WorkloadID: workload}, TraceContext: r.traceContext}
		if !sampledAt.IsZero() {
			input.localDeadline = sampledAt.Add(end.Sub(now))
		}
		return nil
	})
	return input, err
}

func (s *sqlStore) Reconcile(ctx context.Context) error {
	return s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		runs, err := overdueRuns(ctx, tx, micros(now))
		if err != nil {
			return err
		}
		if tx.driver != "" && len(runs) != 0 {
			now, err = s.currentTime(ctx, tx)
			if err != nil {
				return err
			}
		}
		for _, r := range runs {
			if !now.Before(r.Deadline) {
				if err := expireRun(ctx, tx, r, now); err != nil {
					return err
				}
				continue
			}
			// The Run was overdue when selected, but the clock may have moved
			// back before either deadline by the time the locks were acquired.
			if r.Status != RunRunning || now.Before(r.attemptEnds) {
				continue
			}
			const reason = string(AttemptLeaseExpired)
			if err := finishAttempt(ctx, tx, r.ActiveAttemptID, AttemptExpired, now, nil, reason); err != nil {
				return err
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

func overdueRuns(ctx context.Context, tx queries, now int64) ([]storedRun, error) {
	rows, err := tx.QueryContext(ctx, runView+` WHERE (r.status IN ('queued', 'running', 'waiting') AND r.deadline <= ?)
		OR (r.status = 'running' AND r.attempt_ends <= ?)
		ORDER BY r.deadline, r.id LIMIT 32`+tx.lock("r", true), now, now)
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

func (s *sqlStore) ScheduleOccurrences(ctx context.Context, origin RunOrigin) error {
	if s.installed && s.driver != "" {
		return s.scheduleInstalledServerOccurrences(ctx, origin)
	}
	return s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT id, next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= ? ORDER BY next_at, id LIMIT 32`+tx.lock("", true), micros(now))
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
			task, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM execution_tasks WHERE id = ?`, tx.value(occurrence.id)))
			if err != nil {
				return err
			}
			if err := s.scheduleTaskOccurrence(ctx, tx, task, occurrence.due, now, origin); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *sqlStore) scheduleInstalledServerOccurrences(ctx context.Context, origin RunOrigin) error {
	now, err := s.currentTime(ctx, s.queries)
	if err != nil {
		return err
	}
	rows, err := s.QueryContext(ctx, `SELECT id, namespace, next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= ? ORDER BY next_at, id LIMIT 32`, micros(now))
	if err != nil {
		return err
	}
	type candidate struct {
		id, namespace string
		due           int64
	}
	var candidates []candidate
	for rows.Next() {
		var next candidate
		if err := rows.Scan(&next.id, &next.namespace, &next.due); err != nil {
			_ = rows.Close()
			return err
		}
		candidates = append(candidates, next)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	// The snapshot is only a hint. Recheck after taking a namespace and its
	// Task in that order; release both before visiting another candidate.
	for _, next := range candidates {
		if err := s.write(ctx, func(tx queries) error {
			if err := tx.lockAssignmentNamespace(ctx, next.namespace); err != nil {
				return err
			}
			task, err := scanTask(tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM execution_tasks
				WHERE id = ? AND namespace = ? AND next_at = ? FOR UPDATE SKIP LOCKED`, tx.value(next.id), tx.value(next.namespace), next.due))
			if errors.Is(err, ErrNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
			now, err := s.currentTime(ctx, tx)
			if err != nil || now.Before(instant(next.due)) {
				return err
			}
			return s.scheduleTaskOccurrence(ctx, tx, task, next.due, now, origin)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *sqlStore) scheduleTaskOccurrence(ctx context.Context, tx queries, task Task, due int64, now time.Time, origin RunOrigin) error {
	slot, next, err := recurrenceSlots(task.Spec.Schedule, instant(due), now, task.Spec.RunTimeout)
	if err != nil {
		return err
	}
	_, err = s.createRun(ctx, tx, task, "recurring", strconv.FormatInt(micros(slot), 10), nil, now, slot, origin)
	if err != nil && !errors.Is(err, ErrAssignmentUnavailable) {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE execution_tasks SET next_at = ? WHERE id = ?`, micros(next), tx.value(task.ID))
	return err
}
