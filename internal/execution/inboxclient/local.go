package inboxclient

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type localInbox struct {
	service *inbox.Service
	caller  inbox.DeliveryCaller
}

func Local(service *inbox.Service, actor identity.Actor) execution.Inbox {
	return localInbox{service: service, caller: inbox.DeliveryCaller{
		Namespace: actor.Namespace, Authenticated: actor, Expected: actor.Principal,
	}}
}

func Joined(service *inbox.Service) func(identity.Actor, string) execution.Inbox {
	return func(worker identity.Actor, token string) execution.Inbox {
		return localInbox{service: service, caller: inbox.DeliveryCaller{
			Namespace: worker.Namespace, Bearer: token, Expected: worker.Principal,
		}}
	}
}

func (b localInbox) Claim(ctx context.Context, subscription string) (execution.Delivery, bool, error) {
	consumer, err := b.service.Delivery(ctx, b.caller)
	if err != nil {
		return execution.Delivery{}, false, err
	}
	item, found, err := consumer.Claim(subscription)
	if err != nil || !found {
		return execution.Delivery{}, false, err
	}
	return execution.Delivery{Lease: execution.Lease(item.Lease), MessageID: item.MessageID, Publisher: item.Publisher,
		Payload: item.Payload, PublisherTraceparent: item.PublisherTraceparent}, true, nil
}

func (b localInbox) Ack(ctx context.Context, lease execution.Lease) error {
	consumer, err := b.service.Delivery(ctx, b.caller)
	if err != nil {
		return err
	}
	return mapLocalLease(consumer.Ack(inbox.Lease(lease)))
}

func (b localInbox) Reject(ctx context.Context, lease execution.Lease, reason string) error {
	consumer, err := b.service.Delivery(ctx, b.caller)
	if err != nil {
		return err
	}
	return mapLocalLease(consumer.Reject(inbox.Lease(lease), reason))
}

func mapLocalLease(err error) error {
	if errors.Is(err, inbox.ErrStaleLease) {
		return execution.ErrStaleLease
	}
	return err
}
