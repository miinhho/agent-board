package agentboard

import (
	"context"

	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type WorkloadAssignment = wire.WorkloadAssignment
type WorkloadAssignmentReceipt = wire.WorkloadAssignmentReceipt

// GetWorkloadAssignment reads the owner's exact assignment in the configured namespace.
func (e *Execution) GetWorkloadAssignment(ctx context.Context, ownerID string) (*WorkloadAssignment, error) {
	response, err := unary(ctx, e.role, wire.NewExecutionWorkloadAssignmentServiceClient, wire.ExecutionWorkloadAssignmentServiceClient.GetWorkloadAssignment,
		&wire.GetWorkloadAssignmentRequest{Namespace: e.role.namespace, OwnerId: ownerID})
	if err != nil {
		return nil, err
	}
	assignment := response.GetAssignment()
	if assignment == nil {
		return nil, status.Error(codes.DataLoss, "missing workload assignment")
	}
	return assignment, nil
}

// SetWorkloadAssignment updates the assignment if the revision still matches.
// Retry the exact request ID and intent to recover an interrupted reply.
func (e *Execution) SetWorkloadAssignment(ctx context.Context, ownerID, workloadID, requestID string, expectedRevision int64) (*WorkloadAssignmentReceipt, error) {
	response, err := unary(ctx, e.role, wire.NewExecutionWorkloadAssignmentServiceClient, wire.ExecutionWorkloadAssignmentServiceClient.SetWorkloadAssignment,
		&wire.SetWorkloadAssignmentRequest{Namespace: e.role.namespace, OwnerId: ownerID, WorkloadId: workloadID, RequestId: requestID, ExpectedRevision: &expectedRevision})
	if err != nil {
		return nil, err
	}
	return assignmentReceipt(response.GetReceipt())
}

func (e *Execution) ClearWorkloadAssignment(ctx context.Context, ownerID, requestID string, expectedRevision int64) (*WorkloadAssignmentReceipt, error) {
	response, err := unary(ctx, e.role, wire.NewExecutionWorkloadAssignmentServiceClient, wire.ExecutionWorkloadAssignmentServiceClient.ClearWorkloadAssignment,
		&wire.ClearWorkloadAssignmentRequest{Namespace: e.role.namespace, OwnerId: ownerID, RequestId: requestID, ExpectedRevision: &expectedRevision})
	if err != nil {
		return nil, err
	}
	return assignmentReceipt(response.GetReceipt())
}

func assignmentReceipt(receipt *WorkloadAssignmentReceipt) (*WorkloadAssignmentReceipt, error) {
	if receipt.GetAssignment() == nil {
		return nil, status.Error(codes.DataLoss, "missing workload assignment receipt")
	}
	return receipt, nil
}
