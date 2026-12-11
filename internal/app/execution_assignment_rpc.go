package app

import (
	"context"

	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Managed receivers must be composed with live Access decisions and, when
// required, manifest-enrolled workload credential bindings. The production
// app does not select this mode until launch and Inbox honor those bindings.
func newManagedExecutionReceivers(ctx context.Context, store *execution.WorkloadAssignmentStore, cfg execution.Config, operator func(context.Context, identity.Actor) (bool, error), admit execution.WorkloadAssignmentAdmission) (*executionRPC, *executionAssignmentRPC, error) {
	tasks, assignments, err := execution.NewManagedWorkloadAssignmentServices(ctx, store, cfg, operator, admit)
	if err != nil {
		return nil, nil, err
	}
	return &executionRPC{svc: tasks, managedTasks: true}, &executionAssignmentRPC{svc: assignments}, nil
}

type executionAssignmentRPC struct {
	wire.UnimplementedExecutionWorkloadAssignmentServiceServer
	svc *execution.WorkloadAssignmentService
}

func assignmentCaller(ctx context.Context, namespace string) (identity.Actor, error) {
	principal, ok := auth.Principal(ctx)
	if !ok {
		return identity.Actor{}, status.Error(codes.Unauthenticated, "missing verified caller")
	}
	return identity.Actor{Namespace: namespace, Principal: principal}, nil
}

func (r *executionAssignmentRPC) GetWorkloadAssignment(ctx context.Context, req *wire.GetWorkloadAssignmentRequest) (*wire.GetWorkloadAssignmentResponse, error) {
	actor, err := assignmentCaller(ctx, req.GetNamespace())
	if err != nil {
		return nil, err
	}
	assignment, err := r.svc.GetWorkloadAssignment(ctx, actor, req.GetOwnerId())
	if err != nil {
		return nil, executionError(err)
	}
	return &wire.GetWorkloadAssignmentResponse{Assignment: assignmentWire(assignment)}, nil
}

func (r *executionAssignmentRPC) SetWorkloadAssignment(ctx context.Context, req *wire.SetWorkloadAssignmentRequest) (*wire.SetWorkloadAssignmentResponse, error) {
	actor, err := assignmentCaller(ctx, req.GetNamespace())
	if err != nil {
		return nil, err
	}
	var expected *execution.AssignmentRevision
	if req != nil {
		expected = (*execution.AssignmentRevision)(req.ExpectedRevision)
	}
	receipt, err := r.svc.SetWorkloadAssignment(ctx, actor, execution.SetWorkloadAssignmentRequest{
		OwnerID: req.GetOwnerId(), WorkloadID: req.GetWorkloadId(), RequestID: req.GetRequestId(), ExpectedRevision: expected,
	})
	if err != nil {
		return nil, executionError(err)
	}
	return &wire.SetWorkloadAssignmentResponse{Receipt: assignmentReceiptWire(receipt)}, nil
}

func (r *executionAssignmentRPC) ClearWorkloadAssignment(ctx context.Context, req *wire.ClearWorkloadAssignmentRequest) (*wire.ClearWorkloadAssignmentResponse, error) {
	actor, err := assignmentCaller(ctx, req.GetNamespace())
	if err != nil {
		return nil, err
	}
	var expected *execution.AssignmentRevision
	if req != nil {
		expected = (*execution.AssignmentRevision)(req.ExpectedRevision)
	}
	receipt, err := r.svc.ClearWorkloadAssignment(ctx, actor, execution.ClearWorkloadAssignmentRequest{
		OwnerID: req.GetOwnerId(), RequestID: req.GetRequestId(), ExpectedRevision: expected,
	})
	if err != nil {
		return nil, executionError(err)
	}
	return &wire.ClearWorkloadAssignmentResponse{Receipt: assignmentReceiptWire(receipt)}, nil
}

func assignmentWire(value execution.WorkloadAssignment) *wire.WorkloadAssignment {
	return &wire.WorkloadAssignment{Namespace: value.Namespace, OwnerId: value.OwnerID, WorkloadId: value.WorkloadID, Revision: int64(value.Revision)}
}

func assignmentReceiptWire(value execution.WorkloadAssignmentReceipt) *wire.WorkloadAssignmentReceipt {
	action := wire.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_CLEAR
	if value.Action == execution.WorkloadAssignmentSet {
		action = wire.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_SET
	}
	return &wire.WorkloadAssignmentReceipt{RequestId: value.RequestID, ExpectedRevision: int64(value.ExpectedRevision), Action: action, Assignment: assignmentWire(value.Assignment)}
}
