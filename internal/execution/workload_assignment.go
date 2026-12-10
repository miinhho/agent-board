package execution

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrAssignmentDenied      = errors.New("Execution workload assignments require a user namespace operator")
	ErrAssignmentRevision    = errors.New("Execution workload assignment revision changed")
	ErrAssignmentUnavailable = errors.New("Execution workload assignment target is not usable")
	ErrAssignmentCutover     = errors.New("Execution workload assignment cutover cannot be verified")
)

type AssignmentRevision int64

type WorkloadAssignment struct {
	Namespace, OwnerID, WorkloadID string
	Revision                       AssignmentRevision // Zero means no assignment was ever committed; a clear retains its revision.
}

type SetWorkloadAssignmentRequest struct {
	RequestID, OwnerID, WorkloadID string
	ExpectedRevision               *AssignmentRevision
}

type ClearWorkloadAssignmentRequest struct {
	RequestID, OwnerID string
	ExpectedRevision   *AssignmentRevision
}

type WorkloadAssignmentAction string

const (
	WorkloadAssignmentSet   WorkloadAssignmentAction = "set"
	WorkloadAssignmentClear WorkloadAssignmentAction = "clear"
)

type WorkloadAssignmentReceipt struct {
	RequestID        string
	Action           WorkloadAssignmentAction
	ExpectedRevision AssignmentRevision
	Assignment       WorkloadAssignment
}

type assignmentIntent struct {
	requestID, ownerID, workloadID string
	expected                       AssignmentRevision
	action                         WorkloadAssignmentAction
}

type assignmentStore interface {
	readWorkloadAssignment(context.Context, string, string) (WorkloadAssignment, error)
	prepareWorkloadAssignment(context.Context, identity.Actor, assignmentIntent) (WorkloadAssignmentReceipt, bool, error)
	writeWorkloadAssignment(context.Context, identity.Actor, assignmentIntent, error) (WorkloadAssignmentReceipt, error)
}

// WorkloadAssignmentAdmission checks the owner and target workload in the same namespace,
// including the workload's enrollment for Execution. Return typed denial or outage errors.
type WorkloadAssignmentAdmission func(ctx context.Context, namespace, ownerID, workloadID string) error

type WorkloadAssignmentService struct {
	store    assignmentStore
	operator func(context.Context, identity.Actor) (bool, error)
	admit    WorkloadAssignmentAdmission
}

func NewWorkloadAssignmentService(store assignmentStore, operator func(context.Context, identity.Actor) (bool, error), admit WorkloadAssignmentAdmission) (*WorkloadAssignmentService, error) {
	if store == nil || operator == nil || admit == nil {
		return nil, ErrInvalid
	}
	return &WorkloadAssignmentService{store: store, operator: operator, admit: admit}, nil
}

func (s *WorkloadAssignmentService) GetWorkloadAssignment(ctx context.Context, actor identity.Actor, ownerID string) (WorkloadAssignment, error) {
	if err := s.authorize(ctx, actor); err != nil {
		return WorkloadAssignment{}, err
	}
	if !validAssignmentID(ownerID) {
		return WorkloadAssignment{}, ErrInvalid
	}
	return s.store.readWorkloadAssignment(ctx, actor.Namespace, ownerID)
}

func (s *WorkloadAssignmentService) SetWorkloadAssignment(ctx context.Context, actor identity.Actor, req SetWorkloadAssignmentRequest) (WorkloadAssignmentReceipt, error) {
	if err := s.authorize(ctx, actor); err != nil {
		return WorkloadAssignmentReceipt{}, err
	}
	if !validAssignmentRequest(req.RequestID, req.ExpectedRevision) {
		return WorkloadAssignmentReceipt{}, ErrInvalid
	}
	intent := assignmentIntent{req.RequestID, req.OwnerID, req.WorkloadID, *req.ExpectedRevision, WorkloadAssignmentSet}
	receipt, replayed, err := s.store.prepareWorkloadAssignment(ctx, actor, intent)
	if replayed || err != nil {
		return receipt, err
	}
	err = s.admit(ctx, actor.Namespace, req.OwnerID, req.WorkloadID)
	// Even a denied lookup can race a successful exact request. The write
	// fence checks the receipt again before using this result.
	return s.store.writeWorkloadAssignment(ctx, actor, intent, err)
}

func (s *WorkloadAssignmentService) ClearWorkloadAssignment(ctx context.Context, actor identity.Actor, req ClearWorkloadAssignmentRequest) (WorkloadAssignmentReceipt, error) {
	if err := s.authorize(ctx, actor); err != nil {
		return WorkloadAssignmentReceipt{}, err
	}
	if !validAssignmentRequest(req.RequestID, req.ExpectedRevision) {
		return WorkloadAssignmentReceipt{}, ErrInvalid
	}
	intent := assignmentIntent{requestID: req.RequestID, ownerID: req.OwnerID, expected: *req.ExpectedRevision, action: WorkloadAssignmentClear}
	return s.store.writeWorkloadAssignment(ctx, actor, intent, nil)
}

func (s *WorkloadAssignmentService) authorize(ctx context.Context, actor identity.Actor) error {
	if actor.Kind != identity.User || !validAssignmentID(actor.SubjectID) {
		return ErrAssignmentDenied
	}
	if !identity.ValidNamespace(actor.Namespace) {
		return ErrInvalid
	}
	ok, err := s.operator(ctx, actor)
	if err != nil {
		return err
	}
	if !ok {
		return ErrAssignmentDenied
	}
	return nil
}

func validAssignmentRequest(requestID string, expected *AssignmentRevision) bool {
	return validAssignmentID(requestID) && expected != nil && *expected >= 0
}

func validAssignmentID(value string) bool {
	return value != "" && utf8.ValidString(value) && strings.IndexByte(value, 0) == -1
}
