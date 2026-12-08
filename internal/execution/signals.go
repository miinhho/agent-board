package execution

import (
	"context"
	"errors"
	"time"
)

func (s *Service) acceptSignal(ctx context.Context, task Task, delivery Delivery, signal Signal) (string, error) {
	if task.Spec.SignalSubscriptionID == "" || delivery.SubscriptionID != task.Spec.SignalSubscriptionID || delivery.Publisher != task.Spec.SignalPublisher ||
		delivery.MessageID == "" || (signal.RunID == "") != (signal.WaitKey == "") || (signal.RunID == "" && task.Spec.Schedule.Kind != ScheduleEvent) {
		return "", ErrInvalidSignal
	}
	id, err := s.store.CommitSignal(ctx, task, delivery.MessageID, signal)
	if err == nil {
		s.nudge()
	}
	return id, err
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
	tasks, err := s.store.InboxTasks(ctx)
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
