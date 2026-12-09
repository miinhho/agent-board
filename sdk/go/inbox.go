package agentboard

import (
	"context"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Inbox publishes messages and claims explicit, caller-settled deliveries.
type Inbox struct{ role role }

// Delivery holds the opaque lease needed to settle a single claim. Copying
// a Delivery does not renew the lease or permit settling it more than once.
type Delivery struct {
	MessageID, PublisherSubjectID, PublisherKind string
	SubscriptionID, ID                           string
	Payload                                      []byte
	ExpiresAt                                    time.Time
	role                                         role
	lease                                        *wire.Lease
}

// Namespace returns the scope recorded by the original claim.
func (d *Delivery) Namespace() string { return d.lease.GetNamespace() }

func (i *Inbox) Publish(ctx context.Context, topic, messageID string, payload []byte) error {
	_, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.Publish, &wire.PublishRequest{Namespace: i.role.namespace, Topic: topic, MessageId: messageID, Payload: payload})
	return err
}

func (i *Inbox) Subscribe(ctx context.Context, topic, subscriptionID string) error {
	_, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.Subscribe, &wire.SubscribeRequest{Namespace: i.role.namespace, Topic: topic, SubscriptionId: subscriptionID})
	return err
}

// Claim returns (nil, nil) when there is no available delivery.
func (i *Inbox) Claim(ctx context.Context, subscriptionID string) (*Delivery, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.Claim, &wire.ClaimRequest{Namespace: i.role.namespace, SubscriptionId: subscriptionID})
	if err != nil {
		return nil, err
	}
	d := reply.GetDelivery()
	if d == nil {
		return nil, nil
	}
	lease := d.GetLease()
	if lease == nil {
		return nil, status.Error(codes.Internal, "Inbox returned a delivery without a lease")
	}
	if lease.GetNamespace() != i.role.namespace {
		return nil, status.Error(codes.DataLoss, "Inbox returned a lease in a different namespace")
	}
	return &Delivery{MessageID: d.GetMessageId(), PublisherSubjectID: d.GetPublisherSubjectId(), PublisherKind: d.GetPublisherKind(),
		SubscriptionID: lease.GetSubscriptionId(), ID: lease.GetDeliveryId(), Payload: d.GetPayload(), ExpiresAt: timestamp(lease.GetExpiresAt()), role: i.role, lease: lease}, nil
}

func (d *Delivery) Ack(ctx context.Context) error {
	_, err := unary(ctx, d.role, wire.NewInboxServiceClient, wire.InboxServiceClient.Ack, &wire.AckRequest{Namespace: d.Namespace(), Lease: d.lease})
	return err
}

func (d *Delivery) Reject(ctx context.Context, reason string) error {
	_, err := unary(ctx, d.role, wire.NewInboxServiceClient, wire.InboxServiceClient.Reject, &wire.RejectRequest{Namespace: d.Namespace(), Lease: d.lease, Reason: reason})
	return err
}
