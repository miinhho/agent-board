package execution

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	commandStopTimeout  = 5 * time.Second
	commandStopLease    = 10 * time.Second
	commandStopCooldown = time.Second
	commandStopPoll     = 100 * time.Millisecond
)

var errStaleCommandStop = errors.New("command stop lease is no longer current")

// CommandStopClaim leases only an already-recorded stop; it cannot authorize
// stopping a different attempt or submitting a command.
type CommandStopClaim struct {
	Owner                         identity.Actor
	RunID, AttemptID, WorkspaceID string
	WorkloadID                    string
	Token                         string
}

func (s *Service) commandStopLoop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		// Bound each pass; failed or unconfirmed stops go back to a timed queue.
		for range 4 {
			claim, err := s.store.ClaimCommandStop(ctx, "", "")
			if err == nil && claim.RunID == "" {
				break
			}
			if err == nil {
				_, err = s.performCommandStop(ctx, claim)
			}
			if err != nil && !errors.Is(err, errStaleCommandStop) {
				if ctx.Err() == nil {
					s.config.Logger.Error("reconcile execution command stop", "error", err)
				}
				break
			}
		}
		timer.Reset(commandStopPoll)
	}
}

func (s *Service) performCommandStop(ctx context.Context, claim CommandStopClaim) (bool, error) {
	call, cancel := context.WithTimeout(ctx, commandStopTimeout)
	confirmed, err := s.stopClaim(call, claim)
	cancel()
	confirmed = err == nil && confirmed
	settle, done := context.WithTimeout(ctx, time.Second)
	defer done()
	err = s.store.SettleCommandStop(settle, claim, confirmed)
	return confirmed && err == nil, err
}

const stopCandidates = ` FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending' AND COALESCE(d.lease_until, 0) <= ?`

const dueStopCandidates = stopCandidates + ` AND COALESCE(d.retry_at, 0) <= ?`

// Empty IDs select the next due stop. A user replay can request its exact
// pending target before its retry time, but cannot take an unexpired lease.
func (s *sqlStore) ClaimCommandStop(ctx context.Context, runID, attemptID string) (CommandStopClaim, error) {
	if (runID == "") != (attemptID == "") {
		return CommandStopClaim{}, ErrInvalid
	}
	if runID == "" {
		now, err := s.currentTime(ctx, s.queries)
		if err != nil {
			return CommandStopClaim{}, err
		}
		var present int
		// Do not take the SQLite writer lock when polling an idle stop queue.
		err = s.QueryRowContext(ctx, `SELECT 1`+dueStopCandidates+` LIMIT 1`, micros(now), micros(now)).Scan(&present)
		if errors.Is(err, sql.ErrNoRows) {
			return CommandStopClaim{}, nil
		}
		if err != nil {
			return CommandStopClaim{}, err
		}
	}
	var claim CommandStopClaim
	err := s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		stmt := `SELECT cs.run_id, cs.attempt_id` + dueStopCandidates + ` ORDER BY COALESCE(d.retry_at, 0), cs.run_id`
		args := []any{micros(now), micros(now)}
		if runID != "" {
			stmt = `SELECT cs.run_id, cs.attempt_id` + stopCandidates + ` AND cs.run_id = ? AND cs.attempt_id = ?`
			args = []any{micros(now), tx.value(runID), tx.value(attemptID)}
		}
		var target CommandStopClaim
		err = tx.QueryRowContext(ctx, stmt+` LIMIT 1`+tx.lock("cs", true), args...).Scan(&target.RunID, &target.AttemptID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if tx.driver != "" {
			now, err = s.currentTime(ctx, tx)
			if err != nil {
				return err
			}
		}
		target.Token = rand.Text()
		until := micros(now.Add(commandStopLease))
		won, err := tx.insertUnique(ctx, `INSERT INTO execution_command_stop_dispatch (run_id, lease_id, lease_until, retry_at)
			VALUES (?, ?, ?, 0)`, tx.value(target.RunID), target.Token, until)
		if err != nil {
			return err
		}
		if !won {
			// Recheck the lease under the stop row lock: the selection snapshot
			// can predate a peer's commit to the separate dispatch row.
			update := `UPDATE execution_command_stop_dispatch SET lease_id = ?, lease_until = ? WHERE run_id = ? AND lease_until <= ?`
			args := []any{target.Token, until, tx.value(target.RunID), micros(now)}
			if runID == "" {
				update += ` AND retry_at <= ?`
				args = append(args, micros(now))
			}
			result, err := tx.ExecContext(ctx, update, args...)
			if err != nil {
				return err
			}
			n, err := result.RowsAffected()
			if err != nil || n != 1 {
				return err
			}
		}
		var raw []byte
		err = tx.QueryRowContext(ctx, `SELECT t.namespace, t.owner, t.spec
			FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = ?`, tx.value(target.RunID)).
			Scan(&target.Owner.Namespace, &target.Owner.SubjectID, &raw)
		if err != nil {
			return err
		}
		target.WorkloadID, err = s.runWorkload(ctx, tx, target.RunID)
		if err != nil {
			return err
		}
		var spec struct{ WorkspaceID string }
		if err := json.Unmarshal(raw, &spec); err != nil {
			return err
		}
		target.Owner.Kind, target.WorkspaceID = identity.User, spec.WorkspaceID
		claim = target
		return nil
	})
	return claim, err
}

func (s *sqlStore) SettleCommandStop(ctx context.Context, claim CommandStopClaim, confirmed bool) error {
	return s.write(ctx, func(tx queries) error {
		var exact string
		err := tx.QueryRowContext(ctx, `SELECT run_id FROM execution_command_stops WHERE run_id = ? AND attempt_id = ? AND state = 'pending'`+tx.lock("", false),
			tx.value(claim.RunID), tx.value(claim.AttemptID)).Scan(&exact)
		if errors.Is(err, sql.ErrNoRows) {
			return errStaleCommandStop
		}
		if err != nil {
			return err
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		const current = ` WHERE run_id = ? AND lease_id = ? AND lease_until > ?`
		stmt := `DELETE FROM execution_command_stop_dispatch` + current
		args := []any{tx.value(claim.RunID), claim.Token, micros(now)}
		if !confirmed {
			stmt = `UPDATE execution_command_stop_dispatch SET lease_id = '', lease_until = 0, retry_at = ?` + current
			args = []any{micros(now.Add(commandStopCooldown)), tx.value(claim.RunID), claim.Token, micros(now)}
		}
		result, err := tx.ExecContext(ctx, stmt, args...)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return errStaleCommandStop
		}
		if confirmed {
			_, err = tx.ExecContext(ctx, `UPDATE execution_command_stops SET state = 'confirmed' WHERE run_id = ?`, tx.value(claim.RunID))
		}
		return err
	})
}

func ensureCommandStopDispatch(ctx context.Context, q queries) error {
	id, engine := "TEXT", ""
	switch q.driver {
	case "postgres":
		id = "BYTEA"
	case "mysql":
		id, engine = "VARBINARY(64)", " ENGINE=InnoDB"
	}
	if _, err := q.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS execution_command_stop_dispatch (
		run_id `+id+` PRIMARY KEY,
		lease_id VARCHAR(64) NOT NULL,
		lease_until BIGINT NOT NULL,
		retry_at BIGINT NOT NULL,
		FOREIGN KEY (run_id) REFERENCES execution_command_stops (run_id) ON DELETE CASCADE
	)`+engine); err != nil {
		return err
	}
	const index = `execution_command_stops_pending ON execution_command_stops (state, run_id)`
	if q.driver != "mysql" {
		_, err := q.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS `+index)
		return err
	}
	var present int
	err := q.QueryRowContext(ctx, `SELECT 1 FROM information_schema.statistics WHERE table_schema = DATABASE()
		AND table_name = 'execution_command_stops' AND index_name = 'execution_command_stops_pending' LIMIT 1`).Scan(&present)
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	_, err = q.ExecContext(ctx, `CREATE INDEX `+index)
	return err
}
