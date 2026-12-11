package grpctransport

import (
	"context"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type remoteInbox struct {
	client   inboxv1.InboxServiceClient
	token    string
	expected identity.Actor
}

func (b remoteInbox) Claim(ctx context.Context, subscription string) (execution.Delivery, bool, error) {
	var trailer metadata.MD
	ctx = metadata.AppendToOutgoingContext(b.outgoing(ctx), InboxWantTraceparent, "1")
	response, err := b.client.Claim(ctx, &inboxv1.ClaimRequest{Namespace: b.expected.Namespace, SubscriptionId: subscription}, grpc.Trailer(&trailer))
	if err != nil || response.GetDelivery() == nil {
		return execution.Delivery{}, false, err
	}
	delivery := response.GetDelivery()
	lease, err := DecodeInboxLease(delivery.GetLease())
	if err != nil {
		return execution.Delivery{}, false, err
	}
	return execution.Delivery{
		Lease: execution.Lease(lease), MessageID: delivery.GetMessageId(), Payload: delivery.GetPayload(),
		PublisherTraceparent: SingleInboxTraceparent(trailer.Get(InboxPublisherTraceparent)),
		Publisher:            identity.Principal{SubjectID: delivery.GetPublisherSubjectId(), Kind: identity.Kind(delivery.GetPublisherKind())},
	}, true, nil
}

func (b remoteInbox) Ack(ctx context.Context, lease execution.Lease) error {
	_, err := b.client.Ack(b.outgoing(ctx), &inboxv1.AckRequest{Namespace: b.expected.Namespace, Lease: EncodeInboxLease(inbox.Lease(lease))})
	return mapRemoteLease(err)
}
func (b remoteInbox) Reject(ctx context.Context, lease execution.Lease, reason string) error {
	_, err := b.client.Reject(b.outgoing(ctx), &inboxv1.RejectRequest{Namespace: b.expected.Namespace, Lease: EncodeInboxLease(inbox.Lease(lease)), Reason: reason})
	return mapRemoteLease(err)
}

func (b remoteInbox) outgoing(ctx context.Context) context.Context {
	ctx = rpcauth.Outgoing(ctx, b.token)
	headers, _ := metadata.FromOutgoingContext(ctx)
	headers.Set(InboxExpectedWorkload, b.expected.SubjectID)
	return metadata.NewOutgoingContext(ctx, headers)
}
func mapRemoteLease(err error) error {
	if status.Code(err) == codes.FailedPrecondition {
		return execution.ErrStaleLease
	}
	return err
}

func NewInboxClient(client inboxv1.InboxServiceClient, expected identity.Actor, token string) execution.Inbox {
	return remoteInbox{client: client, expected: expected, token: token}
}
