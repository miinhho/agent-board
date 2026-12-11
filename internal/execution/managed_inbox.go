package execution

import "context"

// ManagedInboxConsumer pins a single claim/settlement peer and its live pair
// admission check to the same enrolled workload credential for this poll.
type ManagedInboxConsumer struct {
	Inbox Inbox
	Admit func(context.Context) error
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
