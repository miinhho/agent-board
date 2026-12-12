package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
)

func (s *sqlStore) ActiveAttempts(ctx context.Context, attemptIDs []string) (map[string]struct{}, error) {
	if len(attemptIDs) == 0 {
		return nil, nil
	}
	const batchSize = 256
	active := make(map[string]struct{}, len(attemptIDs))
	args := make([]any, 0, min(batchSize, len(attemptIDs)))
	for batch := range slices.Chunk(attemptIDs, batchSize) {
		args = args[:0]
		for _, id := range batch {
			args = append(args, s.value(id))
		}
		stmt := expandIDList(s.statement(qActiveAttempts), s.driver, 1, len(args))
		if err := s.collectActiveAttempts(ctx, stmt, args, active); err != nil {
			return nil, err
		}
	}
	return active, nil
}

func (s *sqlStore) collectActiveAttempts(ctx context.Context, stmt string, args []any, active map[string]struct{}) error {
	rows, err := s.conn.QueryContext(ctx, stmt, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		active[id] = struct{}{}
	}
	return rows.Err()
}

func (s *sqlStore) NextWake(ctx context.Context, capacity int, canClaim bool, backoff execution.WakeBackoff) (time.Time, time.Time, error) {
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
	find := func(query engineStatement, scheduleAfter, claimAfter, expiryAfter, through int64) (sql.NullInt64, error) {
		var due sql.NullInt64
		err := s.one(ctx, query, scheduleAfter, through, now, capacity, claimAfter, through,
			canClaim, expiryAfter, through, expiryAfter, through).Scan(&due)
		return due, err
	}
	schedule, claim, expiry := after(backoff.Schedule), after(backoff.Claim), after(backoff.Reconcile)
	due, err := find(qVisibleWake, schedule, claim, expiry, math.MaxInt64)
	if err != nil || s.driver == "" || !due.Valid || due.Int64 > now {
		return instant(due.Int64), sampled, err
	}
	// Only currently eligible work has to be lockable. A peer holding a future
	// timer now can release it before its due time.
	due, err = find(qAvailableWake, schedule, claim, expiry, now)
	if err != nil || due.Valid {
		return instant(due.Int64), sampled, err
	}
	due, err = find(qVisibleWake, now, now, now, math.MaxInt64)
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

func (s *sqlStore) Claim(ctx context.Context, capacity int, commandTracked bool) (execution.ClaimedAttempt, error) {
	var input execution.ClaimedAttempt
	err := s.write(ctx, func(tx queries) error {
		// Only claims increase active leases. Serialize that capacity decision across workers.
		if tx.driver != "" {
			var slot int
			if err := tx.one(ctx, qLockCapacity).Scan(&slot); err != nil {
				return err
			}
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		r, err := scanRun(tx.one(ctx, qClaimRunnableRun,
			micros(now), capacity, micros(now)))
		if errors.Is(err, execution.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		task, err := ownerTask(ctx, tx, r.Owner, r.TaskID, false)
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
		end := execution.ClockTime(now.Add(task.Spec.AttemptTimeout))
		if r.Deadline.Before(end) {
			end = r.Deadline
		}
		a := execution.Attempt{ID: rand.Text(), RunID: r.ID, Number: r.AttemptCount + 1, Status: execution.AttemptRunning, StartedAt: now, Deadline: end}
		if _, err := tx.exec(ctx, qInsertAttempt,
			tx.value(a.ID), tx.value(r.ID), a.Number, a.Status, micros(now), micros(end), commandTracked); err != nil {
			return err
		}
		if _, err := tx.exec(ctx, qStartAttempt,
			tx.value(a.ID), micros(end), a.Number, tx.value(r.ID)); err != nil {
			return err
		}
		r.Status, r.ActiveAttemptID, r.AttemptCount, r.ExitCode, r.Error = execution.RunRunning, a.ID, a.Number, nil, ""
		input = execution.ClaimedAttempt{AttemptInput: execution.AttemptInput{Run: r.Run, Attempt: a, Spec: task.Spec, WorkloadID: workload}, TraceContext: r.traceContext}
		if !sampledAt.IsZero() {
			input.LocalDeadline = sampledAt.Add(end.Sub(now))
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
			if r.Status != execution.RunRunning || now.Before(r.attemptEnds) {
				continue
			}
			const reason = string(execution.AttemptLeaseExpired)
			if err := finishAttempt(ctx, tx, r.ActiveAttemptID, execution.AttemptExpired, now, nil, reason); err != nil {
				return err
			}
			task, err := ownerTask(ctx, tx, r.Owner, r.TaskID, false)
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
	rows, err := tx.many(ctx, qClaimOverdueRuns, now, now)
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

func (s *sqlStore) ScheduleOccurrences(ctx context.Context, origin execution.RunOrigin) error {
	if s.installed && s.driver != "" {
		return s.scheduleInstalledServerOccurrences(ctx, origin)
	}
	return s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.many(ctx, qLockTaskOccurrences, micros(now))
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
			task, err := scanTask(tx.one(ctx, qTaskByID, tx.value(occurrence.id)))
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

func (s *sqlStore) scheduleInstalledServerOccurrences(ctx context.Context, origin execution.RunOrigin) error {
	now, err := s.currentTime(ctx, s.queries)
	if err != nil {
		return err
	}
	rows, err := s.many(ctx, qTaskOccurrenceCandidates, micros(now))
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
			task, err := scanTask(tx.one(ctx, qLockTaskOccurrence, tx.value(next.id), tx.value(next.namespace), next.due))
			if errors.Is(err, execution.ErrNotFound) {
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

func (s *sqlStore) scheduleTaskOccurrence(ctx context.Context, tx queries, task execution.Task, due int64, now time.Time, origin execution.RunOrigin) error {
	slot, next, err := execution.RecurrenceSlots(task.Spec.Schedule, instant(due), now, task.Spec.RunTimeout)
	if err != nil {
		return err
	}
	_, err = s.createRun(ctx, tx, task, "recurring", strconv.FormatInt(micros(slot), 10), nil, now, slot, origin)
	if err != nil && !errors.Is(err, execution.ErrAssignmentUnavailable) {
		return err
	}
	_, err = tx.exec(ctx, qSetTaskNextOccurrence, micros(next), tx.value(task.ID))
	return err
}
