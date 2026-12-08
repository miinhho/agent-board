package execution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"
)

func (s *sqliteStore) CommitSignal(ctx context.Context, task Task, messageID string, signal Signal) (string, error) {
	var id string
	err := s.write(ctx, func(tx *sql.Tx) error {
		var err error
		id, err = s.recordSignal(ctx, tx, task, messageID, signal)
		return err
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

func (s *sqliteStore) recordSignal(ctx context.Context, tx *sql.Tx, task Task, messageID string, signal Signal) (string, error) {
	hash := sha256.Sum256(signal.Payload)
	var id, key string
	var priorHash []byte
	err := tx.QueryRowContext(ctx, `SELECT run_id, wait_key, payload_hash FROM execution_receipts WHERE task_id = ? AND message_id = ?`, task.ID, messageID).
		Scan(&id, &key, &priorHash)
	if err == nil {
		if key != signal.WaitKey || (signal.RunID != "" && id != signal.RunID) || !bytes.Equal(priorHash, hash[:]) {
			return "", ErrInvalidSignal
		}
		return id, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	now := clockTime(s.now())
	if signal.RunID == "" {
		r, err := s.createRun(ctx, tx, task, "event", messageID, signal.Payload, now, now)
		if err != nil {
			return "", err
		}
		id = r.ID
	} else {
		if err := s.acceptWake(ctx, tx, task, messageID, signal, now); err != nil {
			return "", err
		}
		id = signal.RunID
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO execution_receipts (task_id, message_id, run_id, wait_key, payload_hash) VALUES (?, ?, ?, ?, ?)`, task.ID, messageID, id, signal.WaitKey, hash[:])
	return id, err
}

func (s *sqliteStore) acceptWake(ctx context.Context, tx *sql.Tx, task Task, messageID string, signal Signal, now time.Time) error {
	r, err := ownerRun(ctx, tx, task.Owner, signal.RunID)
	if errors.Is(err, ErrNotFound) {
		return ErrInvalidSignal
	}
	if err != nil {
		return err
	}
	if r.TaskID != task.ID {
		return ErrInvalidSignal
	}
	var preparedBy string
	var registeredBy, firstMessage sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT prepared_by, registered_by, message_id FROM execution_waits WHERE run_id = ? AND key = ?`, r.ID, signal.WaitKey).
		Scan(&preparedBy, &registeredBy, &firstMessage)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalidSignal
	}
	if err != nil {
		return err
	}
	if registeredBy.Valid {
		if r.Status != RunWaiting || r.WaitKey != signal.WaitKey || !now.Before(r.Deadline) {
			return ErrInvalidSignal
		}
	} else if !active(r, preparedBy, now) {
		return ErrInvalidSignal
	}
	if firstMessage.Valid {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_waits SET message_id = ?, payload = ? WHERE run_id = ? AND key = ?`, messageID, signal.Payload, r.ID, signal.WaitKey); err != nil {
		return err
	}
	if registeredBy.Valid {
		return s.wakeRun(ctx, tx, r.ID, signal.Payload, now)
	}
	return nil
}

func (s *sqliteStore) InboxTasks(ctx context.Context) ([]Task, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+taskColumns+` FROM execution_tasks WHERE subscription <> '' ORDER BY tenant, owner, subscription`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tasks []Task
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}
