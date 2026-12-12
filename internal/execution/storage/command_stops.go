package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	commandStopLease    = 10 * time.Second
	commandStopCooldown = time.Second
)

func (s *sqlStore) NextCommandStop(ctx context.Context) (due, sampled time.Time, err error) {
	sampled, err = s.currentTime(ctx, s.queries)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	var next sql.NullInt64
	if err := s.one(ctx, qNextCommandStop).Scan(&next); err != nil {
		return time.Time{}, time.Time{}, err
	}
	if !next.Valid {
		return time.Time{}, sampled, nil
	}
	return time.UnixMicro(next.Int64).UTC(), sampled, nil
}

// Empty IDs select the next due stop. A user replay can request its exact
// pending target before its retry time, but cannot take an unexpired lease.
func (s *sqlStore) ClaimCommandStop(ctx context.Context, runID, attemptID string) (execution.CommandStopClaim, error) {
	if (runID == "") != (attemptID == "") {
		return execution.CommandStopClaim{}, execution.ErrInvalid
	}
	if runID == "" {
		now, err := s.currentTime(ctx, s.queries)
		if err != nil {
			return execution.CommandStopClaim{}, err
		}
		var present int
		// Do not take the SQLite writer lock when polling an idle stop queue.
		err = s.one(ctx, qHasStopDue, micros(now), micros(now)).Scan(&present)
		if errors.Is(err, sql.ErrNoRows) {
			return execution.CommandStopClaim{}, nil
		}
		if err != nil {
			return execution.CommandStopClaim{}, err
		}
	}
	var claim execution.CommandStopClaim
	err := s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		stmt := qClaimDueStop
		args := []any{micros(now), micros(now)}
		if runID != "" {
			stmt = qClaimExactStop
			args = []any{micros(now), tx.value(runID), tx.value(attemptID)}
		}
		var target execution.CommandStopClaim
		err = tx.one(ctx, stmt, args...).Scan(&target.RunID, &target.AttemptID)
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
		won, err := tx.insertUnique(ctx, qInsertStopLease, tx.value(target.RunID), target.Token, until)
		if err != nil {
			return err
		}
		if !won {
			// Recheck the lease under the stop row lock: the selection snapshot
			// can predate a peer's commit to the separate dispatch row.
			update := qLeaseExactStop
			args := []any{target.Token, until, tx.value(target.RunID), micros(now)}
			if runID == "" {
				update = qLeaseDueStop
				args = append(args, micros(now))
			}
			result, err := tx.exec(ctx, update, args...)
			if err != nil {
				return err
			}
			n, err := result.RowsAffected()
			if err != nil || n != 1 {
				return err
			}
		}
		var raw []byte
		err = tx.one(ctx, qStopTarget, tx.value(target.RunID)).
			Scan(&target.Owner.Namespace, &target.Owner.SubjectID, &raw, &target.TraceContext)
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

func (s *sqlStore) SettleCommandStop(ctx context.Context, claim execution.CommandStopClaim, confirmed bool) error {
	return s.write(ctx, func(tx queries) error {
		var exact string
		err := tx.one(ctx, qLockPendingStop,
			tx.value(claim.RunID), tx.value(claim.AttemptID)).Scan(&exact)
		if errors.Is(err, sql.ErrNoRows) {
			return execution.ErrStaleCommandStop
		}
		if err != nil {
			return err
		}
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		stmt := qDeleteStopLease
		args := []any{tx.value(claim.RunID), claim.Token, micros(now)}
		if !confirmed {
			stmt = qRetryStopLease
			args = []any{micros(now.Add(commandStopCooldown)), tx.value(claim.RunID), claim.Token, micros(now)}
		}
		result, err := tx.exec(ctx, stmt, args...)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return execution.ErrStaleCommandStop
		}
		if confirmed {
			return tx.confirmStop(ctx, claim.RunID)
		}
		return nil
	})
}
