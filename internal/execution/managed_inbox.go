package execution

import (
	"context"
	"encoding/json"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// ManagedInboxConsumer pins a single claim/settlement peer and its live pair
// admission check to the same enrolled workload credential for this poll.
type ManagedInboxConsumer struct {
	Inbox Inbox
	Admit func(context.Context) error
}

// BindManagedInbox uses the same exact workload credential for pair admission
// and every operation on the claim/settlement peer.
func BindManagedInbox(
	consumer func(identity.Actor, string) Inbox,
	bearer func(context.Context, identity.Actor) (string, error),
	admit func(context.Context, string, identity.Actor, string) error,
) func(context.Context, InboxBinding, string) (ManagedInboxConsumer, error) {
	return func(ctx context.Context, binding InboxBinding, workload string) (ManagedInboxConsumer, error) {
		worker := identity.Actor{Namespace: binding.Owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workload}}
		token, err := bearer(ctx, worker)
		if err != nil {
			if ctx.Err() != nil {
				return ManagedInboxConsumer{}, ctx.Err()
			}
			return ManagedInboxConsumer{}, ErrAssignmentAuthorityUnavailable
		}
		if token == "" {
			return ManagedInboxConsumer{}, ErrUnauthorized
		}
		return ManagedInboxConsumer{
			Inbox: consumer(worker, token),
			Admit: func(call context.Context) error { return admit(call, token, binding.Owner, workload) },
		}, nil
	}
}

func DecodeInboxSignal(delivery Delivery) (Signal, error) {
	var value struct {
		RunID   string          `json:"run_id"`
		WaitKey string          `json:"wait_key"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(delivery.Payload, &value); err != nil {
		return Signal{}, err
	}
	return Signal{RunID: value.RunID, WaitKey: value.WaitKey, Payload: value.Payload}, nil
}

// ManagedInboxStore verifies the durable assignment and commits a signal only
// while the assignment used to claim its delivery is still current.
type ManagedInboxStore interface {
	ReadInboxAssignment(context.Context, InboxBinding) (Task, WorkloadAssignment, error)
	VerifyInboxAssignment(context.Context, InboxBinding, WorkloadAssignment) error
	CommitManagedSignal(context.Context, InboxBinding, WorkloadAssignment, Task, string, Signal, RunOrigin) (SignalCommit, error)
}

func (s *Service) consumeManagedInbox(ctx context.Context, binding InboxBinding) error {
	store := s.managedInbox
	task, candidate, err := store.ReadInboxAssignment(ctx, binding)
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
	verify := func(ctx context.Context) error { return store.VerifyInboxAssignment(ctx, binding, candidate) }
	if err := consumer.Admit(ctx); err != nil {
		return err
	}
	if err := verify(ctx); err != nil {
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
			return store.CommitManagedSignal(ctx, binding, candidate, task, messageID, signal, origin)
		})
	}
	return s.settleInbox(ctx, consumer.Inbox, delivery.Lease, accepted, err, verify)
}
