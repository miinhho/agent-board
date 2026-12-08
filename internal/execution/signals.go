package execution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"
)

func (s *Service) acceptSignal(ctx context.Context, task Task, delivery Delivery, signal Signal) (string, error) {
	if task.Spec.SignalSubscriptionID == "" || delivery.SubscriptionID != task.Spec.SignalSubscriptionID || delivery.Publisher != task.Spec.SignalPublisher ||
		delivery.MessageID == "" || (signal.RunID == "") != (signal.WaitKey == "") || (signal.RunID == "" && task.Spec.Schedule.Kind != ScheduleEvent) {
		return "", ErrInvalidSignal
	}
	var id string
	err := s.write(ctx, func(tx *sql.Tx) error {
		var err error
		id, err = s.recordSignal(ctx, tx, task, delivery.MessageID, signal)
		return err
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

func (s *Service) recordSignal(ctx context.Context, tx *sql.Tx, task Task, messageID string, signal Signal) (string, error) {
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

func (s *Service) acceptWake(ctx context.Context, tx *sql.Tx, task Task, messageID string, signal Signal, now time.Time) error {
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
	if firstMessage.Valid {
		return nil // A distinct later message cannot replace the first signal.
	}
	if registeredBy.Valid {
		if r.Status != RunWaiting || r.WaitKey != signal.WaitKey || !now.Before(r.Deadline) {
			return ErrInvalidSignal
		}
	} else if !active(r, preparedBy, now) {
		return ErrInvalidSignal
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_waits SET message_id = ?, payload = ? WHERE run_id = ? AND key = ?`, messageID, signal.Payload, r.ID, signal.WaitKey); err != nil {
		return err
	}
	if registeredBy.Valid {
		return s.wakeRun(ctx, tx, r.ID, signal.Payload, now)
	}
	return nil
}

func (s *Service) inboxLoop(ctx context.Context) {
	tick := time.NewTicker(s.config.PollInterval)
	defer tick.Stop()
	for ctx.Err() == nil {
		if err := s.pollInbox(ctx); err != nil && ctx.Err() == nil {
			s.config.Logger.Error("poll execution subscriptions", "error", err)
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return
		}
	}
}

func (s *Service) pollInbox(ctx context.Context) error {
	tasks, err := s.inboxTasks(ctx)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		inbox := s.config.InboxFor(task.Owner)
		claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := s.consumeInbox(claimCtx, inbox, task)
		cancel()
		if err != nil && ctx.Err() == nil {
			s.config.Logger.Error("consume execution signal", "task", task.ID, "error", err)
		}
	}
	return nil
}

func (s *Service) inboxTasks(ctx context.Context) ([]Task, error) {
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

func (s *Service) consumeInbox(ctx context.Context, inbox Inbox, task Task) error {
	if inbox == nil {
		return ErrUnauthorized
	}
	delivery, found, err := inbox.Claim(ctx, task.Spec.SignalSubscriptionID)
	if err != nil || !found {
		return err
	}
	signal, decodeErr := s.config.DecodeSignal(delivery)
	if decodeErr != nil {
		err = ErrInvalidSignal
	} else {
		_, err = s.acceptSignal(ctx, task, delivery, signal)
	}
	switch {
	case err == nil:
		err = inbox.Ack(ctx, delivery.Lease)
	case errors.Is(err, ErrInvalidSignal):
		err = inbox.Reject(ctx, delivery.Lease, "unauthorized or invalid execution signal")
	}
	if errors.Is(err, ErrStaleLease) {
		return nil // Receipt survives a stale/lost ACK and will deduplicate redelivery.
	}
	return err
}
