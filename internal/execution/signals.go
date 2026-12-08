package execution

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type signalAcceptance struct {
	runID     string
	origin    originSpan
	wake      wakeTrace
	publisher string
	event     bool
}

type wakeTrace struct {
	runTrace
	parked bool
}

func (s *Service) persistSignal(ctx context.Context, task Task, delivery Delivery, signal Signal) (signalAcceptance, error) {
	if task.Spec.SignalSubscriptionID == "" || delivery.SubscriptionID != task.Spec.SignalSubscriptionID || delivery.Publisher != task.Spec.SignalPublisher ||
		delivery.MessageID == "" || (signal.RunID == "") != (signal.WaitKey == "") || (signal.RunID == "" && task.Spec.Schedule.Kind != ScheduleEvent) {
		return signalAcceptance{}, ErrInvalidSignal
	}
	var accepted signalAcceptance
	err := s.write(ctx, func(tx *sql.Tx) error {
		var err error
		accepted, err = s.recordSignal(ctx, tx, task, delivery.MessageID, signal)
		return err
	})
	accepted.publisher = delivery.PublisherTraceparent
	return accepted, err
}

func (s *Service) observeSignal(accepted signalAcceptance, persistErr error) {
	defer accepted.origin.finish(persistErr)
	if persistErr != nil || (!accepted.event && accepted.wake.id == "") ||
		(s.config.Tracer == nil && s.config.ObserveSignal == nil) {
		return
	}
	ctx := context.Background()
	parent := tracecontext.Parse(accepted.publisher)
	outcome := "event"
	span := accepted.origin.span
	if !accepted.event {
		outcome = "wake_buffered"
		if accepted.wake.parked {
			outcome = "wake_ready"
		}
		ctx = s.runTraceParent(ctx, accepted.wake.parent)
		if trace.SpanContextFromContext(ctx).IsValid() {
			ctx, span = s.config.Tracer.Start(ctx, "execution.run.resume_signal",
				trace.WithAttributes(attribute.String("agent_board.run.id", accepted.runID)))
			defer span.End()
		}
	}
	linked := span != nil && span.IsRecording() && parent.IsValid()
	if span != nil {
		ctx = trace.ContextWithSpan(ctx, span)
		if linked {
			span.AddLink(trace.Link{SpanContext: parent})
		}
		span.AddEvent("execution.signal.accepted", trace.WithAttributes(attribute.String("agent_board.signal.outcome", outcome)))
	}
	if observe := s.config.ObserveSignal; observe != nil {
		observe(ctx, accepted.runID, outcome, linked)
	}
}

func (s *Service) recordSignal(ctx context.Context, tx *sql.Tx, task Task, messageID string, signal Signal) (signalAcceptance, error) {
	hash := sha256.Sum256(signal.Payload)
	var id, key string
	var priorHash []byte
	err := tx.QueryRowContext(ctx, `SELECT run_id, wait_key, payload_hash FROM execution_receipts WHERE task_id = ? AND message_id = ?`, task.ID, messageID).
		Scan(&id, &key, &priorHash)
	if err == nil {
		if key != signal.WaitKey || (signal.RunID != "" && id != signal.RunID) || !bytes.Equal(priorHash, hash[:]) {
			return signalAcceptance{}, ErrInvalidSignal
		}
		return signalAcceptance{runID: id}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return signalAcceptance{}, err
	}
	now := clockTime(s.now())
	var accepted signalAcceptance
	if signal.RunID == "" {
		var run Run
		run, accepted.origin, err = s.createRun(ctx, tx, task, "event", messageID, signal.Payload, now, now)
		if err != nil {
			return accepted, err
		}
		accepted.runID = run.ID
		accepted.event = true
	} else {
		accepted.wake, err = s.acceptWake(ctx, tx, task, messageID, signal, now)
		if err != nil {
			return accepted, err
		}
		accepted.runID = signal.RunID
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO execution_receipts (task_id, message_id, run_id, wait_key, payload_hash) VALUES (?, ?, ?, ?, ?)`, task.ID, messageID, accepted.runID, signal.WaitKey, hash[:])
	return accepted, err
}

func (s *Service) acceptWake(ctx context.Context, tx *sql.Tx, task Task, messageID string, signal Signal, now time.Time) (wakeTrace, error) {
	r, err := ownerRun(ctx, tx, task.Owner, signal.RunID)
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
	err = tx.QueryRowContext(ctx, `SELECT prepared_by, registered_by, message_id FROM execution_waits WHERE run_id = ? AND key = ?`, r.ID, signal.WaitKey).
		Scan(&preparedBy, &registeredBy, &firstMessage)
	if errors.Is(err, sql.ErrNoRows) {
		return wakeTrace{}, ErrInvalidSignal
	}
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
	if _, err := tx.ExecContext(ctx, `UPDATE execution_waits SET message_id = ?, payload = ? WHERE run_id = ? AND key = ?`, messageID, signal.Payload, r.ID, signal.WaitKey); err != nil {
		return wakeTrace{}, err
	}
	if registeredBy.Valid {
		if err := s.wakeRun(ctx, tx, r.ID, signal.Payload, now); err != nil {
			return wakeTrace{}, err
		}
	}
	return wakeTrace{runTrace: runTrace{id: r.ID, parent: r.traceContext}, parked: registeredBy.Valid}, nil
}

// Keep Inbox concurrency independent of the runner lease limit.
const inboxClaimLimit = 4

type inboxBinding struct {
	taskID       string
	owner        identity.Principal
	subscription string
}

func (s *Service) inboxLoop(ctx context.Context) {
	tick := time.NewTimer(0)
	defer tick.Stop()
	var workers sync.WaitGroup
	defer workers.Wait()
	// Every active worker can report completion even after cancellation.
	finished := make(chan inboxBinding, inboxClaimLimit)
	active := make(map[inboxBinding]struct{}, inboxClaimLimit)
	var pending []inboxBinding
	for ctx.Err() == nil {
		for len(pending) > 0 && len(active) < inboxClaimLimit && ctx.Err() == nil {
			binding := pending[0]
			pending = pending[1:]
			if _, busy := active[binding]; busy {
				continue
			}
			active[binding] = struct{}{}
			workers.Go(func() {
				s.pollInboxBinding(ctx, binding)
				finished <- binding
			})
		}
		select {
		case binding := <-finished:
			delete(active, binding)
		case <-tick.C:
			// Drain the pending snapshot before adding new work so earlier
			// bindings cannot repeatedly take the slots of later bindings.
			if len(pending) == 0 {
				bindings, err := s.inboxBindings(ctx)
				if err == nil {
					pending = bindings
				} else if ctx.Err() == nil {
					s.config.Logger.Error("poll execution subscriptions", "error", err)
				}
			}
			tick.Reset(s.config.PollInterval)
		case <-ctx.Done():
			return
		}
	}
}

func (s *Service) pollInboxBinding(ctx context.Context, binding inboxBinding) {
	inbox := s.config.InboxFor(binding.owner)
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	err := s.consumeInbox(claimCtx, inbox, binding)
	cancel()
	if err != nil && ctx.Err() == nil {
		s.config.Logger.Error("consume execution signal", "task", binding.taskID, "error", err)
	}
}

func (s *Service) inboxBindings(ctx context.Context) ([]inboxBinding, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, tenant, owner, subscription FROM execution_tasks
		WHERE subscription <> '' ORDER BY tenant, owner, subscription`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var bindings []inboxBinding
	for rows.Next() {
		binding := inboxBinding{owner: identity.Principal{Kind: identity.User}}
		if err := rows.Scan(&binding.taskID, &binding.owner.TenantID, &binding.owner.SubjectID, &binding.subscription); err != nil {
			return nil, err
		}
		bindings = append(bindings, binding)
	}
	return bindings, rows.Err()
}

func (s *Service) consumeInbox(ctx context.Context, inbox Inbox, binding inboxBinding) error {
	if inbox == nil {
		return ErrUnauthorized
	}
	delivery, found, err := inbox.Claim(ctx, binding.subscription)
	if err != nil || !found {
		return err
	}
	var accepted signalAcceptance
	signal, decodeErr := s.config.DecodeSignal(delivery)
	if decodeErr != nil {
		err = ErrInvalidSignal
	} else {
		task, loadErr := ownerTask(ctx, s.db, binding.owner, binding.taskID)
		if loadErr != nil {
			return loadErr
		}
		accepted, err = s.persistSignal(ctx, task, delivery, signal)
	}
	persistErr := err
	switch {
	case err == nil:
		err = inbox.Ack(ctx, delivery.Lease)
	case errors.Is(err, ErrInvalidSignal):
		err = inbox.Reject(ctx, delivery.Lease, "unauthorized or invalid execution signal")
	}
	// A synchronous exporter must not delay settling the lease.
	s.observeSignal(accepted, persistErr)
	if errors.Is(err, ErrStaleLease) {
		return nil // Receipt survives a stale/lost ACK and will deduplicate redelivery.
	}
	return err
}
