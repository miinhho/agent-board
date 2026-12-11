package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

type liveLocalInbox struct {
	localInbox
	admission selectedInboxAdmission
	token     string
}

func (b liveLocalInbox) authorize(ctx context.Context) (context.Context, error) {
	ctx, actor, err := b.admission.admitScope(ctx, b.token, b.actor.Namespace)
	if err != nil {
		return nil, err
	}
	if actor != b.actor {
		return nil, status.Error(codes.PermissionDenied, "Inbox workload credential mismatch")
	}
	return ctx, nil
}

func (b liveLocalInbox) Claim(ctx context.Context, subscription string) (execution.Delivery, bool, error) {
	scoped, err := b.authorize(ctx)
	if err != nil {
		return execution.Delivery{}, false, err
	}
	return b.localInbox.Claim(scoped, subscription)
}

func (b liveLocalInbox) Ack(ctx context.Context, lease execution.Lease) error {
	scoped, err := b.authorize(ctx)
	if err != nil {
		return err
	}
	return b.localInbox.Ack(scoped, lease)
}

func (b liveLocalInbox) Reject(ctx context.Context, lease execution.Lease, reason string) error {
	scoped, err := b.authorize(ctx)
	if err != nil {
		return err
	}
	return b.localInbox.Reject(scoped, lease, reason)
}

func joinedExecutionInbox(svc *inbox.Service, source inboxAuthority, authority string) func(identity.Actor, string) execution.Inbox {
	return func(worker identity.Actor, token string) execution.Inbox {
		return liveLocalInbox{localInbox: localInbox{svc: svc, actor: worker},
			admission: selectedInboxAdmission{source: source, authority: authority}, token: token}
	}
}
