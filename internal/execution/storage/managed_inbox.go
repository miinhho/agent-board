package storage

import (
	"context"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (s *WorkloadAssignmentStore) ReadInboxAssignment(ctx context.Context, binding execution.InboxBinding) (execution.Task, execution.WorkloadAssignment, error) {
	var task execution.Task
	var assignment execution.WorkloadAssignment
	err := s.writeAssignment(ctx, binding.Owner.Namespace, func(q queries) error {
		var err error
		task, err = ownerTask(ctx, q, binding.Owner, binding.TaskID, false)
		if err != nil {
			return err
		}
		assignment, err = inboxAssignment(ctx, q, binding)
		return err
	})
	return task, assignment, err
}

func (s *WorkloadAssignmentStore) VerifyInboxAssignment(ctx context.Context, binding execution.InboxBinding, candidate execution.WorkloadAssignment) error {
	return s.writeAssignment(ctx, binding.Owner.Namespace, func(q queries) error {
		return verifyInboxAssignment(ctx, q, binding, candidate)
	})
}

func (s *WorkloadAssignmentStore) CommitManagedSignal(ctx context.Context, binding execution.InboxBinding, candidate execution.WorkloadAssignment, task execution.Task, messageID string, signal execution.Signal, origin execution.RunOrigin) (execution.SignalCommit, error) {
	var result execution.SignalCommit
	err := s.writeAssignment(ctx, binding.Owner.Namespace, func(q queries) error {
		if err := verifyInboxAssignment(ctx, q, binding, candidate); err != nil {
			return err
		}
		if q.driver != "" {
			if err := q.checkTaskOwner(ctx, task.Owner, task.ID, true); err != nil {
				return err
			}
		}
		var err error
		result, err = s.recordSignal(ctx, q, task, messageID, signal, origin)
		return err
	})
	return result, err
}

func verifyInboxAssignment(ctx context.Context, q queries, binding execution.InboxBinding, candidate execution.WorkloadAssignment) error {
	current, err := inboxAssignment(ctx, q, binding)
	if err != nil {
		return err
	}
	if current != candidate {
		return execution.ErrAssignmentUnavailable
	}
	return nil
}

func verifiedUser(actor identity.Actor) bool {
	return actor.Kind == identity.User && actor.Namespace != "" && actor.SubjectID != ""
}

func inboxAssignment(ctx context.Context, q queries, binding execution.InboxBinding) (execution.WorkloadAssignment, error) {
	if !verifiedUser(binding.Owner) || binding.Subscription == "" {
		return execution.WorkloadAssignment{}, execution.ErrUnauthorized
	}
	var pin string
	err := q.one(ctx, qInboxAssignmentPin,
		q.value(binding.TaskID), q.value(binding.Owner.Namespace), q.value(binding.Owner.SubjectID), q.value(binding.Subscription)).Scan(&pin)
	if errors.Is(err, sql.ErrNoRows) {
		return execution.WorkloadAssignment{}, execution.ErrAssignmentUnavailable
	}
	if err != nil {
		return execution.WorkloadAssignment{}, err
	}
	assignment, err := readWorkloadAssignment(ctx, q, binding.Owner.Namespace, binding.Owner.SubjectID)
	if err != nil {
		return execution.WorkloadAssignment{}, err
	}
	if pin == "" || assignment.WorkloadID != pin {
		return execution.WorkloadAssignment{}, execution.ErrAssignmentUnavailable
	}
	return assignment, nil
}
