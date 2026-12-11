package execution

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var ErrAssignmentAuthorityUnavailable = errors.New("workload assignment authority is unavailable")

// NewManagedWorkloadAssignmentServices binds assignment management and fresh
// Task reservation to the same authority. The caller must provide live owner,
// workload and Execution enrollment checks. Explicit managed polling is
// optional; this constructor does not start any background workers.
func NewManagedWorkloadAssignmentServices(ctx context.Context, store *WorkloadAssignmentStore, config Config, operator func(context.Context, identity.Actor) (bool, error), admit WorkloadAssignmentAdmission) (*Service, *WorkloadAssignmentService, error) {
	if store == nil || config.InboxFor != nil {
		return nil, nil, ErrInvalid
	}
	assignments, err := NewWorkloadAssignmentService(store, operator, admit)
	if err != nil {
		return nil, nil, err
	}
	service, err := NewService(&managedTaskStore{sqlStore: store.store, assignments: store, admit: admit}, config)
	if err != nil {
		return nil, nil, err
	}
	if !store.store.installed {
		// The storage cutover already owns Task discovery initialization.
		if err := store.store.initializeRuntimeSchema(ctx, ensureCommandStopDispatch); err != nil {
			return nil, nil, err
		}
	}
	return service, assignments, nil
}

type managedTaskStore struct {
	*sqlStore
	assignments *WorkloadAssignmentStore
	admit       WorkloadAssignmentAdmission
}

func (s *managedTaskStore) CreateTask(ctx context.Context, actor identity.Actor, key string, spec TaskSpec, origin RunOrigin) (Task, error) {
	reservation, err := prepareTaskReservation(actor, key, spec)
	if err != nil {
		return Task{}, err
	}
	for {
		var candidate WorkloadAssignment
		fresh, err := s.assignmentForTask(ctx, &reservation, func(q queries, current WorkloadAssignment) error {
			candidate = current
			return nil
		})
		if err != nil {
			return Task{}, err
		}
		if !fresh {
			return reservation.task, nil
		}
		if candidate.WorkloadID == "" {
			return Task{}, ErrAssignmentUnavailable
		}

		admissionErr := s.admit(ctx, actor.Namespace, actor.SubjectID, candidate.WorkloadID)
		var changed bool
		_, err = s.assignmentForTask(ctx, &reservation, func(q queries, current WorkloadAssignment) error {
			if current != candidate {
				changed = true
				return nil
			}
			if admissionErr != nil {
				return admissionErr
			}
			return s.reserveTask(ctx, q, &reservation, candidate.WorkloadID, origin)
		})
		if err != nil {
			return Task{}, err
		}
		if !changed {
			return reservation.task, nil
		}
	}
}

func (s *managedTaskStore) assignmentForTask(ctx context.Context, reservation *taskReservation, freshTask func(queries, WorkloadAssignment) error) (fresh bool, err error) {
	actor := reservation.task.Owner
	err = s.assignments.write(ctx, actor.Namespace, func(q queries) error {
		prior, err := replayTask(ctx, q, reservation.key, reservation.raw, reservation.task)
		if err == nil {
			reservation.task = prior
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		fresh = true
		current, err := readWorkloadAssignment(ctx, q, actor.Namespace, actor.SubjectID)
		if err != nil {
			return err
		}
		return freshTask(q, current)
	})
	return fresh, err
}
