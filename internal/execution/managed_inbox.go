package execution

import (
	"context"
	"database/sql"
	"errors"
)

// ManagedInboxConsumer pins a single claim/settlement peer and its live pair
// admission check to the same enrolled workload credential for this poll.
type ManagedInboxConsumer struct {
	Inbox Inbox
	Admit func(context.Context) error
}

func (s *Service) consumeManagedInbox(ctx context.Context, binding InboxBinding) error {
	store := s.managedInbox
	var task Task
	var candidate WorkloadAssignment
	err := store.assignments.write(ctx, binding.Owner.Namespace, func(q queries) error {
		var err error
		task, err = scanTask(q.taskRow(ctx, binding.Owner, binding.TaskID, taskColumns, false))
		if err != nil {
			return err
		}
		candidate, err = inboxAssignment(ctx, q, binding)
		return err
	})
	if err != nil {
		return err
	}
	consumer, err := s.config.ManagedInboxFor(ctx, binding, candidate.WorkloadID)
	if err != nil {
		return err
	}
	if consumer.Inbox == nil || consumer.Admit == nil {
		return ErrUnauthorized
	}
	fence := func(ctx context.Context, operation func(queries) error) error {
		return store.assignments.write(ctx, binding.Owner.Namespace, func(q queries) error {
			current, err := inboxAssignment(ctx, q, binding)
			if err != nil {
				return err
			}
			if current != candidate {
				return ErrAssignmentUnavailable
			}
			if operation != nil {
				return operation(q)
			}
			return nil
		})
	}
	if err := consumer.Admit(ctx); err != nil {
		return err
	}
	if err := fence(ctx, nil); err != nil {
		return err
	}
	delivery, found, err := consumer.Inbox.Claim(ctx, binding.Subscription)
	if err != nil || !found {
		return err
	}
	if delivery.Namespace != binding.Owner.Namespace || delivery.SubscriptionID != binding.Subscription ||
		delivery.DeliveryID == "" || delivery.Token == "" {
		return ErrInvalidSignal
	}
	if err := consumer.Admit(ctx); err != nil {
		return err
	}
	signal, err := s.config.DecodeSignal(delivery)
	var accepted signalAcceptance
	if err != nil {
		err = ErrInvalidSignal
	} else {
		accepted, err = s.persistInboxSignal(ctx, task, delivery, signal, func(ctx context.Context, task Task, messageID string, signal Signal, origin RunOrigin) (SignalCommit, error) {
			var result SignalCommit
			err := fence(ctx, func(q queries) error {
				if store.installed && q.driver != "" {
					if err := q.checkTaskOwner(ctx, task.Owner, task.ID, true); err != nil {
						return err
					}
				}
				var err error
				result, err = store.recordSignal(ctx, q, task, messageID, signal, origin)
				return err
			})
			return result, err
		})
	}
	return s.settleInbox(ctx, consumer.Inbox, delivery.Lease, accepted, err, func(ctx context.Context) error {
		return fence(ctx, nil)
	})
}

func inboxAssignment(ctx context.Context, q queries, binding InboxBinding) (WorkloadAssignment, error) {
	if !verifiedUser(binding.Owner) || binding.Subscription == "" {
		return WorkloadAssignment{}, ErrUnauthorized
	}
	var pin string
	err := q.QueryRowContext(ctx, `SELECT c.workload_id FROM execution_task_inbox_consumers c
JOIN execution_tasks t ON t.id = c.task_id WHERE t.id = ? AND t.namespace = ? AND t.owner = ? AND t.subscription = ?`,
		q.value(binding.TaskID), q.value(binding.Owner.Namespace), q.value(binding.Owner.SubjectID), q.value(binding.Subscription)).Scan(&pin)
	if errors.Is(err, sql.ErrNoRows) {
		return WorkloadAssignment{}, ErrAssignmentUnavailable
	}
	if err != nil {
		return WorkloadAssignment{}, err
	}
	assignment, err := readWorkloadAssignment(ctx, q, binding.Owner.Namespace, binding.Owner.SubjectID)
	if err != nil {
		return WorkloadAssignment{}, err
	}
	if pin == "" || assignment.WorkloadID != pin {
		return WorkloadAssignment{}, ErrAssignmentUnavailable
	}
	return assignment, nil
}
