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

func (s *sqlStore) CheckpointAttempt(ctx context.Context, actor identity.Actor, runID, attemptID string, payload []byte) error {
	return s.write(ctx, func(tx queries) error {
		r, err := lockedRun(ctx, tx, actor, runID)
		if err != nil {
			return err
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		if !active(r, attemptID, now) {
			return ErrStaleAttempt
		}
		_, err = tx.ExecContext(ctx, `UPDATE execution_runs SET checkpoint = ? WHERE id = ?`, payload, tx.value(runID))
		return err
	})
}

// Call PrepareWait before exposing the correlation to the publisher so a
// signal arriving before the park is not lost.
func (s *sqlStore) PrepareWait(ctx context.Context, actor identity.Actor, runID, attemptID, key string) error {
	return s.write(ctx, func(tx queries) error {
		r, err := lockedRun(ctx, tx, actor, runID)
		if err != nil {
			return err
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		if !active(r, attemptID, now) {
			return ErrStaleAttempt
		}
		var subscription string
		if err := tx.QueryRowContext(ctx, `SELECT subscription FROM execution_tasks WHERE id = ?`, tx.value(r.TaskID)).Scan(&subscription); err != nil {
			return err
		}
		if subscription == "" {
			return ErrInvalid
		}
		inserted, err := tx.insertUnique(ctx, `INSERT INTO execution_waits (run_id, "key", prepared_by) VALUES (?, ?, ?)`, tx.value(runID), tx.key(key), tx.value(attemptID))
		if err != nil || inserted {
			return err
		}
		var prior string
		var registeredBy sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT prepared_by, registered_by FROM execution_waits WHERE run_id = ? AND "key" = ?`,
			tx.value(runID), tx.key(key)).Scan(&prior, &registeredBy); err != nil {
			return err
		}
		if registeredBy.Valid {
			return ErrConflict
		}
		if prior != attemptID {
			// Transfer the preparation without disturbing a buffered wake.
			_, err = tx.ExecContext(ctx, `UPDATE execution_waits SET prepared_by = ? WHERE run_id = ? AND "key" = ?`,
				tx.value(attemptID), tx.value(runID), tx.key(key))
			return err
		}
		return nil
	})
}

func (s *sqlStore) ParkAttempt(ctx context.Context, actor identity.Actor, runID, attemptID, key string) (RunTrace, error) {
	var parked RunTrace
	err := s.write(ctx, func(tx queries) error {
		r, err := lockedRun(ctx, tx, actor, runID)
		if err != nil {
			return err
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		parked, err = s.park(ctx, tx, r, attemptID, key, nil, now)
		return err
	})
	return parked, err
}

func (s *sqlStore) park(ctx context.Context, tx queries, r storedRun, attemptID, key string, checkpoint []byte, now time.Time) (RunTrace, error) {
	var preparedBy string
	var registeredBy, messageID sql.NullString
	var payload []byte
	err := tx.QueryRowContext(ctx, `SELECT prepared_by, registered_by, message_id, payload FROM execution_waits WHERE run_id = ? AND "key" = ?`, tx.value(r.ID), tx.key(key)).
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
	if _, err := tx.ExecContext(ctx, `UPDATE execution_waits SET registered_by = ? WHERE run_id = ? AND "key" = ?`, tx.value(attemptID), tx.value(r.ID), tx.key(key)); err != nil {
		return RunTrace{}, err
	}
	if err := finishAttempt(ctx, tx, attemptID, AttemptWaiting, now, nil, ""); err != nil {
		return RunTrace{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'waiting', active_attempt = '', attempt_ends = 0, wait_key = ?, checkpoint = COALESCE(?, checkpoint), "signal" = NULL WHERE id = ?`, tx.value(key), checkpoint, tx.value(r.ID)); err != nil {
		return RunTrace{}, err
	}
	if messageID.Valid {
		if err := s.wakeRun(ctx, tx, r.ID, payload, now); err != nil {
			return RunTrace{}, err
		}
	}
	return RunTrace{RunID: r.ID, Parent: r.traceContext}, nil
}

func (s *sqlStore) wakeRun(ctx context.Context, tx queries, id string, payload []byte, now time.Time) error {
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'queued', "signal" = ?, ready_at = ? WHERE id = ?`, payload, micros(now), tx.value(id))
	return err
}

func (s *sqlStore) CancelRun(ctx context.Context, actor identity.Actor, id string) (Run, string, error) {
	var out Run
	var target string
	err := s.write(ctx, func(tx queries) error {
		r, err := lockedRun(ctx, tx, actor, id)
		if err != nil {
			return err
		}
		switch r.Status {
		case RunQueued, RunRunning, RunWaiting:
		default:
			out = r.Run
			if out.CommandStop == "pending" {
				return tx.QueryRowContext(ctx, `SELECT attempt_id FROM execution_command_stops WHERE run_id = ?`, tx.value(id)).Scan(&target)
			}
			return nil
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		target = r.ActiveAttemptID
		if !now.Before(r.Deadline) {
			if err := expireRun(ctx, tx, r, now); err != nil {
				return err
			}
		} else {
			if err := recordCommandStop(ctx, tx, r.ActiveAttemptID, true); err != nil {
				return err
			}
			if err := finishAttempt(ctx, tx, r.ActiveAttemptID, AttemptCanceled, now, nil, string(AttemptRunCanceled)); err != nil {
				return err
			}
			if err := finishRun(ctx, tx, id, RunCanceled, now, nil, string(AttemptRunCanceled)); err != nil {
				return err
			}
		}
		r, err = ownerRun(ctx, tx, actor, id)
		out = r.Run
		return err
	})
	if err != nil {
		return Run{}, "", err
	}
	if out.CommandStop != "pending" {
		target = ""
	}
	return out, target, nil
}

func recordCommandStop(ctx context.Context, tx queries, attemptID string, includeUntracked bool) error {
	if attemptID == "" {
		return nil
	}
	// Capture the target before the terminal transition removes its active lease.
	_, err := tx.ExecContext(ctx, `INSERT INTO execution_command_stops (run_id, attempt_id, state)
		SELECT run_id, id, CASE WHEN command_tracked THEN 'pending' ELSE 'unconfirmed' END
		FROM execution_attempts WHERE id = ? AND (command_tracked OR ?)`, tx.value(attemptID), includeUntracked)
	return err
}

func finishAttempt(ctx context.Context, tx queries, id string, status AttemptStatus, now time.Time, exit *int, reason string) error {
	if id == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `UPDATE execution_attempts SET status = ?, finished_at = ?, exit_code = ?, error = ? WHERE id = ?`, status, micros(now), exit, reason, tx.value(id))
	return err
}

func finishRun(ctx context.Context, tx queries, id string, status RunStatus, now time.Time, exit *int, reason string) error {
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = ?, finished_at = ?, exit_code = ?, error = ?, active_attempt = '', attempt_ends = 0 WHERE id = ?`,
		status, micros(now), exit, reason, tx.value(id))
	return err
}

func expireRun(ctx context.Context, tx queries, r storedRun, now time.Time) error {
	const reason = string(AttemptRunDeadline)
	if err := recordCommandStop(ctx, tx, r.ActiveAttemptID, false); err != nil {
		return err
	}
	if err := finishAttempt(ctx, tx, r.ActiveAttemptID, AttemptExpired, now, nil, reason); err != nil {
		return err
	}
	return finishRun(ctx, tx, r.ID, RunDeadlineExceeded, now, nil, reason)
}

func recordFailure(ctx context.Context, tx queries, runID string) error {
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET failures = failures + 1 WHERE id = ?`, tx.value(runID))
	return err
}

func (s *sqlStore) failure(ctx context.Context, tx queries, r storedRun, spec TaskSpec, now time.Time, exit *int, reason string) error {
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
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'queued', ready_at = ?, exit_code = ?, error = ?, active_attempt = '', attempt_ends = 0 WHERE id = ?`, micros(due), exit, reason, tx.value(r.ID))
	return err
}

// Back off this Run, not the dispatcher or the owner, so other runnable
// work can take the released slot immediately.
const launchAdmissionCooldown = time.Second

func deferLaunch(ctx context.Context, tx queries, r storedRun, id string, now time.Time, reason AttemptReason) error {
	if err := finishAttempt(ctx, tx, id, AttemptCanceled, now, nil, string(reason)); err != nil {
		return err
	}
	due := now.Add(launchAdmissionCooldown)
	if r.Deadline.Before(due) {
		due = r.Deadline
	}
	_, err := tx.ExecContext(ctx, `UPDATE execution_runs SET status = 'queued', ready_at = ?, active_attempt = '',
		attempt_ends = 0, error = ? WHERE id = ?`, micros(due), string(reason), tx.value(r.ID))
	return err
}

func (s *sqlStore) CompleteAttempt(ctx context.Context, input AttemptInput, result Outcome, runErr error) (RunTrace, error) {
	var parked RunTrace
	err := s.write(ctx, func(tx queries) error {
		r, err := lockedRun(ctx, tx, input.Run.Owner, input.Run.ID)
		if err != nil {
			return err
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		id := input.Attempt.ID
		if !active(r, id, now) {
			return ErrStaleAttempt
		}
		if rejected, ok := runErr.(*AttemptNotSubmitted); ok && rejected.matches(input) {
			return deferLaunch(ctx, tx, r, id, now, rejected.Reason)
		}
		if runErr == nil && result.Wait != nil {
			if result.ExitCode == 0 && result.Wait.Key != "" {
				parked, err = s.park(ctx, tx, r, id, result.Wait.Key, result.Checkpoint, now)
				if !errors.Is(err, ErrInvalid) && !errors.Is(err, ErrConflict) {
					return err
				}
			}
			const reason = string(AttemptInvalidWait)
			if err := finishAttempt(ctx, tx, id, AttemptFailed, now, nil, reason); err != nil {
				return err
			}
			if err := recordFailure(ctx, tx, r.ID); err != nil {
				return err
			}
			return finishRun(ctx, tx, r.ID, RunFailed, now, nil, reason)
		}
		if runErr == nil && result.Checkpoint != nil {
			if _, err := tx.ExecContext(ctx, `UPDATE execution_runs SET checkpoint = ? WHERE id = ?`, result.Checkpoint, tx.value(r.ID)); err != nil {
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
		reason := string(AttemptRunnerError)
		if runErr == nil {
			exit, reason = &result.ExitCode, string(AttemptNonzeroExit)
		}
		if err := finishAttempt(ctx, tx, id, AttemptFailed, now, exit, reason); err != nil {
			return err
		}
		return s.failure(ctx, tx, r, input.Spec, now, exit, reason)
	})
	return parked, err
}
