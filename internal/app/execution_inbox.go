package app

import (
	"context"
	"encoding/json"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// Pair and lease operations share the exact scoped bearer chosen for the binding.
type managedExecutionInbox struct {
	authority string
	access    executionPairAdmission
	consumer  func(identity.Actor, string) execution.Inbox
	bearer    func(context.Context, identity.Actor) (string, error)
}

func (s managedExecutionInbox) bind(ctx context.Context, binding execution.InboxBinding, workerID string) (execution.ManagedInboxConsumer, error) {
	worker := identity.Actor{Namespace: binding.Owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workerID}}
	token, err := s.bearer(ctx, worker)
	if err != nil {
		if ctx.Err() != nil {
			return execution.ManagedInboxConsumer{}, ctx.Err()
		}
		return execution.ManagedInboxConsumer{}, execution.ErrAssignmentAuthorityUnavailable
	}
	if token == "" {
		return execution.ManagedInboxConsumer{}, execution.ErrUnauthorized
	}
	return execution.ManagedInboxConsumer{
		Inbox: s.consumer(worker, token),
		Admit: func(call context.Context) error {
			return admitInstalledPair(call, s.access, s.authority, token, binding.Owner, worker.SubjectID)
		},
	}, nil
}

func decodeSignal(delivery execution.Delivery) (execution.Signal, error) {
	var value struct {
		RunID   string          `json:"run_id"`
		WaitKey string          `json:"wait_key"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(delivery.Payload, &value); err != nil {
		return execution.Signal{}, err
	}
	return execution.Signal{RunID: value.RunID, WaitKey: value.WaitKey, Payload: value.Payload}, nil
}
