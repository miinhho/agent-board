package execution

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"strconv"
	"time"
)

func (s *sqliteStore) ActiveAttempts(ctx context.Context) (map[string]struct{}, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT active_attempt FROM execution_runs WHERE status = 'running'`)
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

const runnable = ` WHERE r.status = 'queued' AND r.deadline > max(r.ready_at, ?)
	AND (SELECT count(*) FROM execution_runs WHERE status = 'running') < ?`

func (s *sqliteStore) NextWake(ctx context.Context, capacity int, canClaim bool) (time.Time, error) {
	var due sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT min(at) FROM (
			SELECT (SELECT next_at FROM execution_tasks WHERE next_at <> 0 ORDER BY next_at LIMIT 1) AS at
			UNION ALL
			SELECT (SELECT r.ready_at FROM execution_runs r`+runnable+` ORDER BY r.ready_at LIMIT 1) WHERE ?
		)`, micros(s.now()), capacity, canClaim).Scan(&due)
	return instant(due.Int64), err
}

func (s *sqliteStore) Claim(ctx context.Context, capacity int) (AttemptInput, error) {
	var input AttemptInput
	err := s.write(ctx, func(tx *sql.Tx) error {
		now := clockTime(s.now())
		r, err := scanRun(tx.QueryRowContext(ctx, runView+runnable+` AND r.ready_at <= ? ORDER BY r.ready_at, r.id LIMIT 1`,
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
		end := clockTime(now.Add(task.Spec.AttemptTimeout))
		if r.Deadline.Before(end) {
			end = r.Deadline
		}
		a := Attempt{ID: rand.Text(), RunID: r.ID, Number: r.AttemptCount + 1, Status: AttemptRunning, StartedAt: now, Deadline: end}
		if _, err := tx.ExecContext(ctx, `INSERT INTO execution_attempts (id, run_id, number, status, started_at, deadline) VALUES (?, ?, ?, ?, ?, ?)`,
			a.ID, r.ID, a.Number, a.Status, micros(now), micros(end)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'running', active_attempt = ?, attempt_ends = ?, attempt_count = ?, exit_code = NULL, error = '' WHERE id = ?`,
			a.ID, micros(end), a.Number, r.ID); err != nil {
			return err
		}
		r.Status, r.ActiveAttemptID, r.AttemptCount, r.ExitCode, r.Error = RunRunning, a.ID, a.Number, nil, ""
		input = AttemptInput{Run: r.Run, Attempt: a, Spec: task.Spec}
		return nil
	})
	return input, err
}

func (s *sqliteStore) Reconcile(ctx context.Context) error {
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
			const reason = "attempt lease expired"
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

func overdueRuns(ctx context.Context, tx *sql.Tx, now int64) ([]storedRun, error) {
	rows, err := tx.QueryContext(ctx, runView+` WHERE (r.status IN ('queued', 'running', 'waiting') AND r.deadline <= ?)
		OR (r.status = 'running' AND r.attempt_ends <= ?)
		ORDER BY r.deadline, r.id LIMIT 32`, now, now)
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

func (s *sqliteStore) ScheduleOccurrences(ctx context.Context) error {
	return s.write(ctx, func(tx *sql.Tx) error {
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
			// Coalesce downtime into the latest due slot, without shifting the cadence.
			interval := task.Spec.Schedule.Every.Microseconds()
			slot := now.UnixMicro() - (now.UnixMicro()-occurrence.due)%interval
			if _, err := s.createRun(ctx, tx, task, "recurring", strconv.FormatInt(slot, 10), nil, now, instant(slot)); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `UPDATE execution_tasks SET next_at = ? WHERE id = ?`, slot+interval, task.ID); err != nil {
				return err
			}
		}
		return nil
	})
}
