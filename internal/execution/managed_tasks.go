package execution

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var ErrAssignmentAuthorityUnavailable = errors.New("workload assignment authority is unavailable")

// InstalledStore fences fresh Task reservation and managed delivery against
// the same workload assignments used to pin Runs.
type InstalledStore interface {
	Store
	AssignmentStore
	ManagedInboxStore
	PrepareManagedTask(ctx context.Context, actor identity.Actor, key string, spec TaskSpec) (prior Task, candidate WorkloadAssignment, err error)
	ReserveManagedTask(ctx context.Context, actor identity.Actor, key string, spec TaskSpec, candidate WorkloadAssignment, admissionErr error, origin RunOrigin) (task Task, retry bool, err error)
}

// NewManagedWorkloadAssignmentServices binds assignment management and fresh
// Task reservation to the same authority. The caller must provide live owner,
// workload and Execution enrollment checks. It does not start workers.
func NewManagedWorkloadAssignmentServices(store InstalledStore, config Config, operator func(context.Context, identity.Actor) (bool, error), admit WorkloadAssignmentAdmission) (*Service, *WorkloadAssignmentService, error) {
	if store == nil || config.InboxFor != nil {
		return nil, nil, ErrInvalid
	}
	assignments, err := NewWorkloadAssignmentService(store, operator, admit)
	if err != nil {
		return nil, nil, err
	}
	service, err := newService(config, true)
	if err != nil {
		return nil, nil, err
	}
	service.store = &managedTaskStore{InstalledStore: store, admit: admit}
	if config.ManagedInboxFor != nil {
		service.managedInbox = store
	}
	return service, assignments, nil
}

type managedTaskStore struct {
	InstalledStore
	admit WorkloadAssignmentAdmission
}

func (s *managedTaskStore) CreateTask(ctx context.Context, actor identity.Actor, key string, spec TaskSpec, origin RunOrigin) (Task, error) {
	for {
		prior, candidate, err := s.PrepareManagedTask(ctx, actor, key, spec)
		if err != nil || prior.ID != "" {
			return prior, err
		}
		if candidate.WorkloadID == "" {
			return Task{}, ErrAssignmentUnavailable
		}
		admissionErr := s.admit(ctx, actor.Namespace, actor.SubjectID, candidate.WorkloadID)
		task, retry, err := s.ReserveManagedTask(ctx, actor, key, spec, candidate, admissionErr, origin)
		if !retry || err != nil {
			return task, err
		}
	}
}
