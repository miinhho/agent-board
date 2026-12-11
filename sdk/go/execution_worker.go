package agentboard

import (
	"context"

	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
)

// Worker binds program operations to an actual Run and active Attempt, using
// the verified owner's token supplied by the launcher or operator. It does not
// reuse the Execution role's default credential or impersonate the owner.
func (e *Execution) Worker(ownerToken, runID, attemptID string) *Worker {
	r := e.role
	r.endpoint.Token = ownerToken
	return &Worker{role: r, runID: runID, attemptID: attemptID}
}

// Worker exposes attempt-level operations for a running program.
type Worker struct {
	role             role
	runID, attemptID string
}

func (w *Worker) Checkpoint(ctx context.Context, checkpoint []byte) error {
	_, err := unary(ctx, w.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.SaveCheckpoint, &wire.SaveCheckpointRequest{Namespace: w.role.namespace, RunId: w.runID, AttemptId: w.attemptID, Checkpoint: checkpoint})
	return err
}

func (w *Worker) PrepareWait(ctx context.Context, key string) error {
	_, err := unary(ctx, w.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.PrepareWait, &wire.PrepareWaitRequest{Namespace: w.role.namespace, RunId: w.runID, AttemptId: w.attemptID, Key: key})
	return err
}

func (w *Worker) Park(ctx context.Context, key string) error {
	_, err := unary(ctx, w.role, wire.NewExecutionServiceClient, wire.ExecutionServiceClient.ParkAttempt, &wire.ParkAttemptRequest{Namespace: w.role.namespace, RunId: w.runID, AttemptId: w.attemptID, Key: key})
	return err
}
