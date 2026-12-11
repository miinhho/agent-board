package storage

import (
	"context"
	"database/sql"
	"errors"
	"github.com/miinhho/agent-board/internal/execution"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func active(r storedRun, attemptID string, now time.Time) bool {
	return r.Status == execution.RunRunning && r.ActiveAttemptID == attemptID && now.Before(r.attemptEnds)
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
			return execution.ErrStaleAttempt
		}
		_, err = tx.exec(ctx, qSetCheckpoint, payload, tx.value(runID))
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
			return execution.ErrStaleAttempt
		}
		var subscription string
		if err := tx.one(ctx, qTaskSubscription, tx.value(r.TaskID)).Scan(&subscription); err != nil {
			return err
		}
		if subscription == "" {
			return execution.ErrInvalid
		}
		inserted, err := tx.insertUnique(ctx, qInsertWait, tx.value(runID), tx.key(key), tx.value(attemptID))
		if err != nil || inserted {
			return err
		}
		var prior string
		var registeredBy sql.NullString
		if err := tx.one(ctx, qWaitPreparation,
			tx.value(runID), tx.key(key)).Scan(&prior, &registeredBy); err != nil {
			return err
		}
		if registeredBy.Valid {
			return execution.ErrConflict
		}
		if prior != attemptID {
			// Transfer the preparation without disturbing a buffered wake.
			_, err = tx.exec(ctx, qPrepareWait,
				tx.value(attemptID), tx.value(runID), tx.key(key))
			return err
		}
		return nil
	})
}

func (s *sqlStore) ParkAttempt(ctx context.Context, actor identity.Actor, runID, attemptID, key string) (execution.RunTrace, error) {
	var parked execution.RunTrace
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

func (s *sqlStore) park(ctx context.Context, tx queries, r storedRun, attemptID, key string, checkpoint []byte, now time.Time) (execution.RunTrace, error) {
	var preparedBy string
	var registeredBy, messageID sql.NullString
	var payload []byte
	err := tx.one(ctx, qWaitRegistration, tx.value(r.ID), tx.key(key)).
		Scan(&preparedBy, &registeredBy, &messageID, &payload)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return execution.RunTrace{}, err
	}
	if registeredBy.Valid && registeredBy.String == attemptID {
		return execution.RunTrace{}, nil
	}
	if !active(r, attemptID, now) {
		return execution.RunTrace{}, execution.ErrStaleAttempt
	}
	if err != nil {
		return execution.RunTrace{}, execution.ErrInvalid
	}
	if preparedBy != attemptID {
		return execution.RunTrace{}, execution.ErrConflict
	}
	if _, err := tx.exec(ctx, qRegisterWait, tx.value(attemptID), tx.value(r.ID), tx.key(key)); err != nil {
		return execution.RunTrace{}, err
	}
	if err := finishAttempt(ctx, tx, attemptID, execution.AttemptWaiting, now, nil, ""); err != nil {
		return execution.RunTrace{}, err
	}
	if _, err := tx.exec(ctx, qParkRun, tx.value(key), checkpoint, tx.value(r.ID)); err != nil {
		return execution.RunTrace{}, err
	}
	if messageID.Valid {
		if err := s.wakeRun(ctx, tx, r.ID, payload, now); err != nil {
			return execution.RunTrace{}, err
		}
	}
	return execution.RunTrace{RunID: r.ID, Parent: r.traceContext}, nil
}

func (s *sqlStore) wakeRun(ctx context.Context, tx queries, id string, payload []byte, now time.Time) error {
	_, err := tx.exec(ctx, qWakeRun, payload, micros(now), tx.value(id))
	return err
}

func (s *sqlStore) CancelRun(ctx context.Context, actor identity.Actor, id string) (execution.Run, string, error) {
	var out execution.Run
	var target string
	err := s.write(ctx, func(tx queries) error {
		r, err := lockedRun(ctx, tx, actor, id)
		if err != nil {
			return err
		}
		switch r.Status {
		case execution.RunQueued, execution.RunRunning, execution.RunWaiting:
		default:
			out = r.Run
			if out.CommandStop == "pending" {
				return tx.one(ctx, qPendingStopAttempt, tx.value(id)).Scan(&target)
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
			if err := finishAttempt(ctx, tx, r.ActiveAttemptID, execution.AttemptCanceled, now, nil, string(execution.AttemptRunCanceled)); err != nil {
				return err
			}
			if err := finishRun(ctx, tx, id, execution.RunCanceled, now, nil, string(execution.AttemptRunCanceled)); err != nil {
				return err
			}
		}
		r, err = ownerRun(ctx, tx, actor, id)
		out = r.Run
		return err
	})
	if err != nil {
		return execution.Run{}, "", err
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
	_, err := tx.exec(ctx, qRecordCommandStop, tx.value(attemptID), includeUntracked)
	return err
}

func finishAttempt(ctx context.Context, tx queries, id string, status execution.AttemptStatus, now time.Time, exit *int, reason string) error {
	if id == "" {
		return nil
	}
	_, err := tx.exec(ctx, qFinishAttempt, status, micros(now), exit, reason, tx.value(id))
	return err
}

func finishRun(ctx context.Context, tx queries, id string, status execution.RunStatus, now time.Time, exit *int, reason string) error {
	_, err := tx.exec(ctx, qFinishRun,
		status, micros(now), exit, reason, tx.value(id))
	return err
}

func expireRun(ctx context.Context, tx queries, r storedRun, now time.Time) error {
	const reason = string(execution.AttemptRunDeadline)
	if err := recordCommandStop(ctx, tx, r.ActiveAttemptID, false); err != nil {
		return err
	}
	if err := finishAttempt(ctx, tx, r.ActiveAttemptID, execution.AttemptExpired, now, nil, reason); err != nil {
		return err
	}
	return finishRun(ctx, tx, r.ID, execution.RunDeadlineExceeded, now, nil, reason)
}

func recordFailure(ctx context.Context, tx queries, runID string) error {
	_, err := tx.exec(ctx, qIncrementFailures, tx.value(runID))
	return err
}

func (s *sqlStore) failure(ctx context.Context, tx queries, r storedRun, spec execution.TaskSpec, now time.Time, exit *int, reason string) error {
	if err := recordFailure(ctx, tx, r.ID); err != nil {
		return err
	}
	if r.Failures+1 >= spec.MaxFailures {
		return finishRun(ctx, tx, r.ID, execution.RunFailed, now, exit, reason)
	}
	due := execution.ClockTime(now.Add(spec.RetryDelay))
	// A retry at the deadline is never claimable; reconcile expires it there.
	if r.Deadline.Before(due) {
		due = r.Deadline
	}
	_, err := tx.exec(ctx, qRetryRun, micros(due), exit, reason, tx.value(r.ID))
	return err
}

// Back off this Run, not the dispatcher or the owner, so other runnable
// work can take the released slot immediately.
const launchAdmissionCooldown = time.Second

func deferLaunch(ctx context.Context, tx queries, r storedRun, id string, now time.Time, reason execution.AttemptReason) error {
	if err := finishAttempt(ctx, tx, id, execution.AttemptCanceled, now, nil, string(reason)); err != nil {
		return err
	}
	due := now.Add(launchAdmissionCooldown)
	if r.Deadline.Before(due) {
		due = r.Deadline
	}
	_, err := tx.exec(ctx, qDeferRun, micros(due), string(reason), tx.value(r.ID))
	return err
}

func (s *sqlStore) CompleteAttempt(ctx context.Context, input execution.AttemptInput, result execution.Outcome, runErr error) (execution.RunTrace, error) {
	var parked execution.RunTrace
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
			return execution.ErrStaleAttempt
		}
		if reason, ok := execution.PreSubmissionReason(input, runErr); ok {
			return deferLaunch(ctx, tx, r, id, now, reason)
		}
		if runErr == nil && result.Wait != nil {
			if result.ExitCode == 0 && result.Wait.Key != "" {
				parked, err = s.park(ctx, tx, r, id, result.Wait.Key, result.Checkpoint, now)
				if !errors.Is(err, execution.ErrInvalid) && !errors.Is(err, execution.ErrConflict) {
					return err
				}
			}
			const reason = string(execution.AttemptInvalidWait)
			if err := finishAttempt(ctx, tx, id, execution.AttemptFailed, now, nil, reason); err != nil {
				return err
			}
			if err := recordFailure(ctx, tx, r.ID); err != nil {
				return err
			}
			return finishRun(ctx, tx, r.ID, execution.RunFailed, now, nil, reason)
		}
		if runErr == nil && result.Checkpoint != nil {
			if _, err := tx.exec(ctx, qSetCheckpoint, result.Checkpoint, tx.value(r.ID)); err != nil {
				return err
			}
		}
		if runErr == nil && result.ExitCode == 0 {
			if err := finishAttempt(ctx, tx, id, execution.AttemptSucceeded, now, &result.ExitCode, ""); err != nil {
				return err
			}
			return finishRun(ctx, tx, r.ID, execution.RunSucceeded, now, &result.ExitCode, "")
		}
		var exit *int
		reason := string(execution.AttemptRunnerError)
		if runErr == nil {
			exit, reason = &result.ExitCode, string(execution.AttemptNonzeroExit)
		}
		if err := finishAttempt(ctx, tx, id, execution.AttemptFailed, now, exit, reason); err != nil {
			return err
		}
		return s.failure(ctx, tx, r, input.Spec, now, exit, reason)
	})
	return parked, err
}
