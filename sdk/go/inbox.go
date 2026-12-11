package agentboard

import (
	"context"

	wire "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Inbox publishes messages, settles claimed deliveries, and inspects Inbox state.
type Inbox struct{ role role }

type PublicationReceipt struct {
	MessageID string
}

type SubscriptionReceipt struct {
	SubscriptionID string
}

func (i *Inbox) Publish(ctx context.Context, topic, messageID string, payload []byte) error {
	_, err := i.publish(ctx, topic, messageID, payload)
	return err
}

// PublishWithReceipt returns durable acceptance, not a delivery or processing result.
func (i *Inbox) PublishWithReceipt(ctx context.Context, topic, messageID string, payload []byte) (PublicationReceipt, error) {
	reply, err := i.publish(ctx, topic, messageID, payload)
	if err != nil {
		return PublicationReceipt{}, err
	}
	receipt := reply.GetReceipt()
	if receipt == nil {
		return PublicationReceipt{}, status.Error(codes.Internal, "Inbox response omitted the publication receipt")
	}
	return PublicationReceipt{MessageID: receipt.GetMessageId()}, nil
}

func (i *Inbox) publish(ctx context.Context, topic, messageID string, payload []byte) (*wire.PublishResponse, error) {
	return unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.Publish, &wire.PublishRequest{Namespace: i.role.namespace, Topic: topic, MessageId: messageID, Payload: payload})
}

func (i *Inbox) Subscribe(ctx context.Context, topic, subscriptionID string) error {
	_, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.Subscribe, &wire.SubscribeRequest{Namespace: i.role.namespace, Topic: topic, SubscriptionId: subscriptionID})
	return err
}

func (i *Inbox) RegisterSubscription(ctx context.Context, topic, subscriptionID, workloadID string) error {
	_, err := i.registerSubscription(ctx, topic, subscriptionID, workloadID)
	return err
}

func (i *Inbox) RegisterSubscriptionWithReceipt(ctx context.Context, topic, subscriptionID, workloadID string) (SubscriptionReceipt, error) {
	reply, err := i.registerSubscription(ctx, topic, subscriptionID, workloadID)
	if err != nil {
		return SubscriptionReceipt{}, err
	}
	receipt := reply.GetReceipt()
	if receipt == nil {
		return SubscriptionReceipt{}, status.Error(codes.Internal, "Inbox response omitted the subscription receipt")
	}
	return SubscriptionReceipt{SubscriptionID: receipt.GetSubscriptionId()}, nil
}

func (i *Inbox) registerSubscription(ctx context.Context, topic, subscriptionID, workloadID string) (*wire.RegisterSubscriptionResponse, error) {
	return unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.RegisterSubscription, &wire.RegisterSubscriptionRequest{
		Namespace: i.role.namespace, Topic: topic, SubscriptionId: subscriptionID, WorkloadId: workloadID,
	})
}
