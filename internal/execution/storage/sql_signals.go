package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"github.com/miinhho/agent-board/internal/execution"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type wakeTrace struct {
	execution.RunTrace
	parked bool
}

func (s *sqlStore) CommitSignal(ctx context.Context, task execution.Task, messageID string, signal execution.Signal, origin execution.RunOrigin) (execution.SignalCommit, error) {
	var accepted execution.SignalCommit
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

func (s *sqlStore) recordSignal(ctx context.Context, tx queries, task execution.Task, messageID string, signal execution.Signal, origin execution.RunOrigin) (execution.SignalCommit, error) {
	hash := sha256.Sum256(signal.Payload)
	var id, key string
	var priorHash []byte
	err := tx.one(ctx, qSignalReceipt, tx.value(task.ID), tx.key(messageID)).
		Scan(&id, &key, &priorHash)
	if err == nil {
		if key != signal.WaitKey || (signal.RunID != "" && id != signal.RunID) || !bytes.Equal(priorHash, hash[:]) {
			return execution.SignalCommit{}, execution.ErrInvalidSignal
		}
		return execution.SignalCommit{RunID: id}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return execution.SignalCommit{}, err
	}
	var accepted execution.SignalCommit
	if signal.RunID == "" {
		var run execution.Run
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return execution.SignalCommit{}, err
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
	err = tx.insertSignalReceipt(ctx, task.ID, messageID, accepted.RunID, signal.WaitKey, hash[:])
	return accepted, err
}

func (s *sqlStore) acceptWake(ctx context.Context, tx queries, task execution.Task, messageID string, signal execution.Signal) (wakeTrace, error) {
	r, err := lockedRun(ctx, tx, task.Owner, signal.RunID)
	if errors.Is(err, execution.ErrNotFound) {
		return wakeTrace{}, execution.ErrInvalidSignal
	}
	if err != nil {
		return wakeTrace{}, err
	}
	if r.TaskID != task.ID {
		return wakeTrace{}, execution.ErrInvalidSignal
	}
	var preparedBy string
	var registeredBy, firstMessage sql.NullString
	err = tx.one(ctx, qWaitSignal, tx.value(r.ID), tx.key(signal.WaitKey)).
		Scan(&preparedBy, &registeredBy, &firstMessage)
	if errors.Is(err, sql.ErrNoRows) {
		return wakeTrace{}, execution.ErrInvalidSignal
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
		if r.Status != execution.RunWaiting || r.WaitKey != signal.WaitKey || !now.Before(r.Deadline) {
			return wakeTrace{}, execution.ErrInvalidSignal
		}
	} else if !active(r, preparedBy, now) {
		return wakeTrace{}, execution.ErrInvalidSignal
	}
	if firstMessage.Valid {
		return wakeTrace{}, nil
	}
	if _, err := tx.exec(ctx, qBufferWake, tx.key(messageID), signal.Payload, tx.value(r.ID), tx.key(signal.WaitKey)); err != nil {
		return wakeTrace{}, err
	}
	if registeredBy.Valid {
		if err := s.wakeRun(ctx, tx, r.ID, signal.Payload, now); err != nil {
			return wakeTrace{}, err
		}
	}
	return wakeTrace{RunTrace: execution.RunTrace{RunID: r.ID, Parent: r.traceContext}, parked: registeredBy.Valid}, nil
}

func (s *sqlStore) InboxBindings(ctx context.Context) ([]execution.InboxBinding, error) {
	rows, err := s.many(ctx, qInboxBindings)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var bindings []execution.InboxBinding
	for rows.Next() {
		binding := execution.InboxBinding{Owner: identity.Actor{Principal: identity.Principal{Kind: identity.User}}}
		if err := rows.Scan(&binding.TaskID, &binding.Owner.Namespace, &binding.Owner.SubjectID, &binding.Subscription); err != nil {
			return nil, err
		}
		bindings = append(bindings, binding)
	}
	return bindings, rows.Err()
}
