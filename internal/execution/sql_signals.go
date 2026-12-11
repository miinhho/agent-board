package execution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type wakeTrace struct {
	RunTrace
	parked bool
}

func (s *sqlStore) CommitSignal(ctx context.Context, task Task, messageID string, signal Signal, origin RunOrigin) (SignalCommit, error) {
	var accepted SignalCommit
	err := s.write(ctx, func(tx queries) error {
		if s.installed {
			if err := tx.lockAssignmentNamespace(ctx, task.Owner.Namespace); err != nil {
				return err
			}
		}
		if err := tx.checkTaskOwner(ctx, task.Owner, task.ID, true); err != nil {
			return err
		}
		var err error
		accepted, err = s.recordSignal(ctx, tx, task, messageID, signal, origin)
		return err
	})
	return accepted, err
}

func (s *sqlStore) recordSignal(ctx context.Context, tx queries, task Task, messageID string, signal Signal, origin RunOrigin) (SignalCommit, error) {
	hash := sha256.Sum256(signal.Payload)
	var id, key string
	var priorHash []byte
	err := tx.QueryRowContext(ctx, `SELECT run_id, wait_key, payload_hash FROM execution_receipts WHERE task_id = ? AND message_id = ?`, tx.value(task.ID), tx.key(messageID)).
		Scan(&id, &key, &priorHash)
	if err == nil {
		if key != signal.WaitKey || (signal.RunID != "" && id != signal.RunID) || !bytes.Equal(priorHash, hash[:]) {
			return SignalCommit{}, ErrInvalidSignal
		}
		return SignalCommit{RunID: id}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return SignalCommit{}, err
	}
	var accepted SignalCommit
	if signal.RunID == "" {
		var run Run
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return SignalCommit{}, err
		}
		run, err = s.createRun(ctx, tx, task, "event", messageID, signal.Payload, now, now, origin)
		if err != nil {
			return accepted, err
		}
		accepted.RunID = run.ID
		accepted.Outcome = "event"
	} else {
		wake, err := s.acceptWake(ctx, tx, task, messageID, signal)
		if err != nil {
			return accepted, err
		}
		accepted.RunID = signal.RunID
		if wake.RunID != "" {
			accepted.TraceContext = wake.Parent
			accepted.Outcome = "wake_buffered"
			if wake.parked {
				accepted.Outcome = "wake_ready"
			}
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO execution_receipts (task_id, message_id, run_id, wait_key, payload_hash) VALUES (?, ?, ?, ?, ?)`, tx.value(task.ID), tx.key(messageID), tx.value(accepted.RunID), tx.value(signal.WaitKey), hash[:])
	return accepted, err
}

func (s *sqlStore) acceptWake(ctx context.Context, tx queries, task Task, messageID string, signal Signal) (wakeTrace, error) {
	r, err := lockedRun(ctx, tx, task.Owner, signal.RunID)
	if errors.Is(err, ErrNotFound) {
		return wakeTrace{}, ErrInvalidSignal
	}
	if err != nil {
		return wakeTrace{}, err
	}
	if r.TaskID != task.ID {
		return wakeTrace{}, ErrInvalidSignal
	}
	var preparedBy string
	var registeredBy, firstMessage sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT prepared_by, registered_by, message_id FROM execution_waits WHERE run_id = ? AND "key" = ?`, tx.value(r.ID), tx.key(signal.WaitKey)).
		Scan(&preparedBy, &registeredBy, &firstMessage)
	if errors.Is(err, sql.ErrNoRows) {
		return wakeTrace{}, ErrInvalidSignal
	}
	if err != nil {
		return wakeTrace{}, err
	}
	// Waiting for the Run lock may have crossed an attempt or Run deadline.
	now, err := s.currentTime(ctx, tx)
	if err != nil {
		return wakeTrace{}, err
	}
	if registeredBy.Valid {
		if r.Status != RunWaiting || r.WaitKey != signal.WaitKey || !now.Before(r.Deadline) {
			return wakeTrace{}, ErrInvalidSignal
		}
	} else if !active(r, preparedBy, now) {
		return wakeTrace{}, ErrInvalidSignal
	}
	if firstMessage.Valid {
		return wakeTrace{}, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_waits SET message_id = ?, payload = ? WHERE run_id = ? AND "key" = ?`, tx.key(messageID), signal.Payload, tx.value(r.ID), tx.key(signal.WaitKey)); err != nil {
		return wakeTrace{}, err
	}
	if registeredBy.Valid {
		if err := s.wakeRun(ctx, tx, r.ID, signal.Payload, now); err != nil {
			return wakeTrace{}, err
		}
	}
	return wakeTrace{RunTrace: RunTrace{RunID: r.ID, Parent: r.traceContext}, parked: registeredBy.Valid}, nil
}

func (s *sqlStore) InboxBindings(ctx context.Context) ([]InboxBinding, error) {
	rows, err := s.QueryContext(ctx, `SELECT id, namespace, owner, subscription FROM execution_tasks
		WHERE subscription <> '' ORDER BY namespace, owner, subscription`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var bindings []InboxBinding
	for rows.Next() {
		binding := InboxBinding{Owner: identity.Actor{Principal: identity.Principal{Kind: identity.User}}}
		if err := rows.Scan(&binding.TaskID, &binding.Owner.Namespace, &binding.Owner.SubjectID, &binding.Subscription); err != nil {
			return nil, err
		}
		bindings = append(bindings, binding)
	}
	return bindings, rows.Err()
}
