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

const (
	scheduleWake = iota
	claimWake
	deadlineWake
	leaseWake
	dispatchKinds
)

type dispatchTimes [dispatchKinds]sql.NullInt64

func readDispatchTimes(row *sql.Row) (dispatchTimes, error) {
	var times dispatchTimes
	err := row.Scan(&times[scheduleWake], &times[claimWake], &times[deadlineWake], &times[leaseWake])
	return times, err
}

func (s *sqlStore) DiscoverDispatch(ctx context.Context, capacity int, canClaim bool, backoff execution.WakeBackoff) (execution.DispatchWake, error) {
	sampled, err := s.currentTime(ctx, s.queries)
	if err != nil {
		return execution.DispatchWake{}, err
	}
	now := micros(sampled)
	visible := func(scheduleAfter, claimAfter, expiryAfter int64, includeClaim bool) (dispatchTimes, error) {
		return readDispatchTimes(s.one(ctx, qVisibleWake, scheduleAfter, includeClaim, now, capacity,
			claimAfter, expiryAfter, expiryAfter))
	}
	schedule, claim, reconcile := dispatchCutoff(backoff.Schedule), dispatchCutoff(backoff.Claim), dispatchCutoff(backoff.Reconcile)
	times, err := visible(schedule, claim, reconcile, canClaim)
	if err != nil {
		return execution.DispatchWake{}, err
	}

	wake := execution.DispatchWake{Sampled: sampled}
	if s.driver != "" {
		var due [dispatchKinds]bool
		for kind, at := range times {
			due[kind] = at.Valid && at.Int64 <= now
		}
		if due != [dispatchKinds]bool{} {
			// Probe only due branches. A peer can release a future row before its timer fires.
			available, err := readDispatchTimes(s.one(ctx, qAvailableWake,
				due[scheduleWake], now, schedule, due[claimWake], now, capacity, now, claim,
				due[deadlineWake], now, reconcile, due[leaseWake], now, reconcile))
			if err != nil {
				return execution.DispatchWake{}, err
			}
			var locked [dispatchKinds]bool
			for kind, at := range available {
				if due[kind] {
					times[kind] = at
					locked[kind] = !at.Valid
				}
			}
			if locked != [dispatchKinds]bool{} {
				// Skipped due rows must not hide a shorter future timer in their branch.
				future, err := visible(now, now, now, locked[claimWake])
				if err != nil {
					return execution.DispatchWake{}, err
				}
				for kind, skipped := range locked {
					if skipped {
						times[kind] = future[kind]
					}
				}
				latest, err := s.currentTime(ctx, s.queries)
				if err != nil {
					return execution.DispatchWake{}, err
				}
				wake.LockedUntil = latest.Add(lockedWorkRetry)
			}
		}
	}
	expiry, lease := times[deadlineWake], times[leaseWake]
	if lease.Valid && (!expiry.Valid || lease.Int64 < expiry.Int64) {
		expiry = lease
	}
	wake.Schedule = instant(times[scheduleWake].Int64)
	wake.Claim = instant(times[claimWake].Int64)
	wake.Reconcile = instant(expiry.Int64)
	return wake, nil
}

const lockedWorkRetry = 50 * time.Millisecond

func dispatchCutoff(after time.Time) int64 {
	if after.IsZero() {
		return math.MinInt64
	}
	return micros(after)
}

func (s *sqlStore) Claim(ctx context.Context, capacity int, commandTracked bool, after time.Time) (execution.ClaimedAttempt, error) {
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
			micros(now), capacity, micros(now), dispatchCutoff(after)))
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

func (s *sqlStore) Reconcile(ctx context.Context, after time.Time) error {
	cutoff := dispatchCutoff(after)
	return s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		runs, err := overdueRuns(ctx, tx, micros(now), cutoff)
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
			deadlineDue := micros(r.Deadline) > cutoff && !now.Before(r.Deadline)
			leaseDue := r.Status == execution.RunRunning && micros(r.attemptEnds) > cutoff && !now.Before(r.attemptEnds)
			if !deadlineDue && !leaseDue {
				continue
			}
			if !now.Before(r.Deadline) {
				if err := expireRun(ctx, tx, r, now); err != nil {
					return err
				}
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

func overdueRuns(ctx context.Context, tx queries, now, cutoff int64) ([]storedRun, error) {
	rows, err := tx.many(ctx, qClaimOverdueRuns, now, cutoff, now, cutoff)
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

func (s *sqlStore) ScheduleOccurrences(ctx context.Context, origin execution.RunOrigin, after time.Time) error {
	cutoff := dispatchCutoff(after)
	if s.installed && s.driver != "" {
		return s.scheduleInstalledServerOccurrences(ctx, origin, cutoff)
	}
	return s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.many(ctx, qLockTaskOccurrences, micros(now), cutoff)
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

func (s *sqlStore) scheduleInstalledServerOccurrences(ctx context.Context, origin execution.RunOrigin, cutoff int64) error {
	now, err := s.currentTime(ctx, s.queries)
	if err != nil {
		return err
	}
	// The autocommit probe skips locked rows before applying the batch limit.
	// Closing the result releases its locks before taking any namespace lock.
	rows, err := s.many(ctx, qTaskOccurrenceCandidates, micros(now), cutoff)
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
