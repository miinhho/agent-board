package execution

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func active(r storedRun, attemptID string, now time.Time) bool {
	return r.Status == RunRunning && r.ActiveAttemptID == attemptID && now.Before(r.attemptEnds)
}

func (s *sqliteStore) CheckpointAttempt(ctx context.Context, actor identity.Principal, runID, attemptID string, payload []byte) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		r, err := ownerRun(ctx, tx, actor, runID)
		if err != nil {
			return err
		}
		if !active(r, attemptID, clockTime(s.now())) {
			return ErrStaleAttempt
		}
		_, err = tx.ExecContext(ctx, `UPDATE execution_runs SET checkpoint = ? WHERE id = ?`, payload, runID)
		return err
	})
}

// Call PrepareWait before exposing the correlation to the publisher so a
// signal arriving before the park is not lost.
func (s *sqliteStore) PrepareWait(ctx context.Context, actor identity.Principal, runID, attemptID, key string) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		r, err := ownerRun(ctx, tx, actor, runID)
		if err != nil {
			return err
		}
		if !active(r, attemptID, clockTime(s.now())) {
			return ErrStaleAttempt
		}
		var subscription string
		if err := tx.QueryRowContext(ctx, `SELECT subscription FROM execution_tasks WHERE id = ?`, r.TaskID).Scan(&subscription); err != nil {
			return err
		}
		if subscription == "" {
			return ErrInvalid
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO execution_waits (run_id, key, prepared_by) VALUES (?, ?, ?) ON CONFLICT DO NOTHING`, runID, key, attemptID); err != nil {
			return err
		}
		var prior string
		if err := tx.QueryRowContext(ctx, `SELECT prepared_by FROM execution_waits WHERE run_id = ? AND key = ?`, runID, key).Scan(&prior); err != nil {
			return err
		}
		if prior != attemptID {
			return ErrConflict
		}
		return nil
	})
}

func (s *sqliteStore) ParkAttempt(ctx context.Context, actor identity.Principal, runID, attemptID, key string) (RunTrace, error) {
	var parked RunTrace
	err := s.write(ctx, func(tx *sql.Tx) error {
		r, err := ownerRun(ctx, tx, actor, runID)
		if err != nil {
			return err
		}
		parked, err = s.park(ctx, tx, r, attemptID, key, nil, clockTime(s.now()))
		return err
	})
	return parked, err
}

func (s *sqliteStore) park(ctx context.Context, tx *sql.Tx, r storedRun, attemptID, key string, checkpoint []byte, now time.Time) (RunTrace, error) {
	var preparedBy string
	var registeredBy, messageID sql.NullString
	var payload []byte
	err := tx.QueryRowContext(ctx, `SELECT prepared_by, registered_by, message_id, payload FROM execution_waits WHERE run_id = ? AND key = ?`, r.ID, key).
		Scan(&preparedBy, &registeredBy, &messageID, &payload)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return RunTrace{}, err
	}
	if registeredBy.Valid && registeredBy.String == attemptID {
		return RunTrace{}, nil
	}
	if !active(r, attemptID, now) {
		return RunTrace{}, ErrStaleAttempt
	}
	if err != nil {
		return RunTrace{}, ErrInvalid
	}
	if preparedBy != attemptID {
		return RunTrace{}, ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_waits SET registered_by = ? WHERE run_id = ? AND key = ?`, attemptID, r.ID, key); err != nil {
		return RunTrace{}, err
	}
	if err := finishAttempt(ctx, tx, attemptID, AttemptWaiting, now, nil, ""); err != nil {
		return RunTrace{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'waiting', active_attempt = '', attempt_ends = 0, wait_key = ?, checkpoint = COALESCE(?, checkpoint), signal = NULL WHERE id = ?`, key, checkpoint, r.ID); err != nil {
		return RunTrace{}, err
	}
	if messageID.Valid {
		if err := s.wakeRun(ctx, tx, r.ID, payload, now); err != nil {
			return RunTrace{}, err
		}
	}
	return RunTrace{RunID: r.ID, Parent: r.traceContext}, nil
}

func (s *sqliteStore) wakeRun(ctx context.Context, tx *sql.Tx, id string, payload []byte, now time.Time) error {
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'queued', signal = ?, ready_at = ? WHERE id = ?`, payload, micros(now), id)
	return err
}

func (s *sqliteStore) CancelRun(ctx context.Context, actor identity.Principal, id string) (Run, error) {
	var out Run
	err := s.write(ctx, func(tx *sql.Tx) error {
		r, err := ownerRun(ctx, tx, actor, id)
		if err != nil {
			return err
		}
		switch r.Status {
		case RunQueued, RunRunning, RunWaiting:
		default:
			out = r.Run
			return nil
		}
		now := clockTime(s.now())
		if !now.Before(r.Deadline) {
			if err := expireRun(ctx, tx, r, now); err != nil {
				return err
			}
		} else {
			if err := finishAttempt(ctx, tx, r.ActiveAttemptID, AttemptCanceled, now, nil, "run canceled"); err != nil {
				return err
			}
			if err := finishRun(ctx, tx, id, RunCanceled, now, nil, "run canceled"); err != nil {
				return err
			}
		}
		r, err = ownerRun(ctx, tx, actor, id)
		out = r.Run
		return err
	})
	if err != nil {
		return Run{}, err
	}
	return out, nil
}

func finishAttempt(ctx context.Context, tx *sql.Tx, id string, status AttemptStatus, now time.Time, exit *int, reason string) error {
	if id == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `UPDATE execution_attempts SET status = ?, finished_at = ?, exit_code = ?, error = ? WHERE id = ?`, status, micros(now), exit, reason, id)
	return err
}

func finishRun(ctx context.Context, tx *sql.Tx, id string, status RunStatus, now time.Time, exit *int, reason string) error {
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = ?, finished_at = ?, exit_code = ?, error = ?, active_attempt = '', attempt_ends = 0 WHERE id = ?`,
		status, micros(now), exit, reason, id)
	return err
}

func expireRun(ctx context.Context, tx *sql.Tx, r storedRun, now time.Time) error {
	const reason = "run deadline exceeded"
	if err := finishAttempt(ctx, tx, r.ActiveAttemptID, AttemptExpired, now, nil, reason); err != nil {
		return err
	}
	return finishRun(ctx, tx, r.ID, RunDeadlineExceeded, now, nil, reason)
}

func recordFailure(ctx context.Context, tx *sql.Tx, runID string) error {
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET failures = failures + 1 WHERE id = ?`, runID)
	return err
}

func (s *sqliteStore) failure(ctx context.Context, tx *sql.Tx, r storedRun, spec TaskSpec, now time.Time, exit *int, reason string) error {
	if err := recordFailure(ctx, tx, r.ID); err != nil {
		return err
	}
	if r.Failures+1 >= spec.MaxFailures {
		return finishRun(ctx, tx, r.ID, RunFailed, now, exit, reason)
	}
	due := clockTime(now.Add(spec.RetryDelay))
	// A retry at the deadline is never claimable; reconcile expires it there.
	if r.Deadline.Before(due) {
		due = r.Deadline
	}
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'queued', ready_at = ?, exit_code = ?, error = ?, active_attempt = '', attempt_ends = 0 WHERE id = ?`, micros(due), exit, reason, r.ID)
	return err
}

func (s *sqliteStore) CompleteAttempt(ctx context.Context, input AttemptInput, result Outcome, runErr error) (RunTrace, error) {
	var parked RunTrace
	err := s.write(ctx, func(tx *sql.Tx) error {
		r, err := ownerRun(ctx, tx, input.Run.Owner, input.Run.ID)
		if err != nil {
			return err
		}
		now := clockTime(s.now())
		id := input.Attempt.ID
		if !active(r, id, now) {
			return ErrStaleAttempt
		}
		if runErr == nil && result.Wait != nil {
			if result.ExitCode == 0 && result.Wait.Key != "" {
				parked, err = s.park(ctx, tx, r, id, result.Wait.Key, result.Checkpoint, now)
				if !errors.Is(err, ErrInvalid) && !errors.Is(err, ErrConflict) {
					return err
				}
			}
			const reason = "program requested an unprepared or invalid wait"
			if err := finishAttempt(ctx, tx, id, AttemptFailed, now, nil, reason); err != nil {
				return err
			}
			if err := recordFailure(ctx, tx, r.ID); err != nil {
				return err
			}
			return finishRun(ctx, tx, r.ID, RunFailed, now, nil, reason)
		}
		if runErr == nil && result.Checkpoint != nil {
			if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET checkpoint = ? WHERE id = ?`, result.Checkpoint, r.ID); err != nil {
				return err
			}
		}
		if runErr == nil && result.ExitCode == 0 {
			if err := finishAttempt(ctx, tx, id, AttemptSucceeded, now, &result.ExitCode, ""); err != nil {
				return err
			}
			return finishRun(ctx, tx, r.ID, RunSucceeded, now, &result.ExitCode, "")
		}
		var exit *int
		reason := "runner error"
		if runErr == nil {
			exit, reason = &result.ExitCode, "program exited unsuccessfully"
		}
		if err := finishAttempt(ctx, tx, id, AttemptFailed, now, exit, reason); err != nil {
			return err
		}
		return s.failure(ctx, tx, r, input.Spec, now, exit, reason)
	})
	return parked, err
}
