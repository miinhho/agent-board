package storage

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (s *WorkloadAssignmentStore) PrepareManagedTask(ctx context.Context, actor identity.Actor, key string, spec execution.TaskSpec) (execution.Task, execution.WorkloadAssignment, error) {
	reservation, err := prepareTaskReservation(actor, key, spec)
	if err != nil {
		return execution.Task{}, execution.WorkloadAssignment{}, err
	}
	var candidate execution.WorkloadAssignment
	prior, err := s.withTaskAssignment(ctx, &reservation, func(_ queries, current execution.WorkloadAssignment) error {
		candidate = current
		return nil
	})
	return prior, candidate, err
}

func (s *WorkloadAssignmentStore) ReserveManagedTask(ctx context.Context, actor identity.Actor, key string, spec execution.TaskSpec, candidate execution.WorkloadAssignment, admissionErr error, origin execution.RunOrigin) (execution.ManagedTaskReservation, error) {
	reservation, err := prepareTaskReservation(actor, key, spec)
	if err != nil {
		return execution.ManagedTaskReservation{}, err
	}
	var retry bool
	prior, err := s.withTaskAssignment(ctx, &reservation, func(q queries, current execution.WorkloadAssignment) error {
		if current != candidate {
			retry = true
			return nil
		}
		if admissionErr != nil {
			return admissionErr
		}
		return s.reserveTask(ctx, q, &reservation, candidate.WorkloadID, origin)
	})
	if err != nil {
		return execution.ManagedTaskReservation{}, err
	}
	if retry {
		return execution.ManagedTaskReservation{Retry: true}, nil
	}
	if prior.ID != "" {
		return execution.ManagedTaskReservation{Task: prior}, nil
	}
	return execution.ManagedTaskReservation{Task: reservation.task, Created: reservation.inserted}, nil
}

func (s *WorkloadAssignmentStore) withTaskAssignment(ctx context.Context, reservation *taskReservation, fresh func(queries, execution.WorkloadAssignment) error) (execution.Task, error) {
	actor := reservation.task.Owner
	var prior execution.Task
	err := s.writeAssignment(ctx, actor.Namespace, func(q queries) error {
		stored, err := replayTask(ctx, q, reservation.key, reservation.raw, reservation.task)
		if err == nil {
			prior = stored
			return nil
		}
		if !errors.Is(err, execution.ErrNotFound) {
			return err
		}
		assignment, err := readWorkloadAssignment(ctx, q, actor.Namespace, actor.SubjectID)
		if err != nil {
			return err
		}
		return fresh(q, assignment)
	})
	return prior, err
}
