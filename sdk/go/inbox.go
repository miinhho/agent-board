package agentboard

import (
	"context"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Inbox publishes messages, settles claimed deliveries, and inspects Inbox state.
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

type SubscriptionSummary struct {
	SubscriptionID, Topic, WorkloadID string
	TopicOmitted, WorkloadIDOmitted   bool
}

type SubscriptionPage struct {
	Subscriptions           []SubscriptionSummary
	NextAfterSubscriptionID string
}

type DeliverySummary struct {
	DeliveryID, MessageID, PublisherSubjectID, PublisherKind, State string
	MessageIDOmitted, PublisherSubjectIDOmitted                     bool
}

type DeliveryPage struct {
	Deliveries          []DeliverySummary
	NextAfterDeliveryID string
}

type PublicationReceipt struct {
	MessageID string
}

type SubscriptionReceipt struct {
	SubscriptionID string
}

type PublicationDeliverySummary struct {
	DeliveryID, SubscriptionID, State string
	SubscriptionIDOmitted             bool
}

type PublicationDeliveryPage struct {
	Deliveries          []PublicationDeliverySummary
	NextAfterDeliveryID string
}

type DeliveryDetail struct {
	Delivery               DeliverySummary
	PayloadPreview         []byte
	PayloadTruncated       bool
	RejectionReason        string
	RejectionReasonOmitted bool
}

// Namespace returns the scope recorded by the original claim.
func (d *Delivery) Namespace() string { return d.lease.GetNamespace() }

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

type SubscriptionWorkloadPage struct {
	WorkloadIDs   []string
	NextPageToken string
}

// ListSubscriptionWorkloads requires an Access-backed namespace operator.
func (i *Inbox) ListSubscriptionWorkloads(ctx context.Context, pageToken string, pageSize int32) (SubscriptionWorkloadPage, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.ListSubscriptionWorkloads, &wire.ListSubscriptionWorkloadsRequest{
		Namespace: i.role.namespace, PageToken: pageToken, PageSize: pageSize,
	})
	if err != nil {
		return SubscriptionWorkloadPage{}, err
	}
	return SubscriptionWorkloadPage{WorkloadIDs: reply.GetWorkloadIds(), NextPageToken: reply.GetNextPageToken()}, nil
}

func (i *Inbox) ListSubscriptions(ctx context.Context, afterSubscriptionID string, pageSize int32) (SubscriptionPage, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.ListSubscriptions, &wire.ListSubscriptionsRequest{
		Namespace: i.role.namespace, AfterSubscriptionId: afterSubscriptionID, PageSize: pageSize,
	})
	if err != nil {
		return SubscriptionPage{}, err
	}
	return subscriptionPage(reply.GetSubscriptions(), reply.GetNextAfterSubscriptionId()), nil
}

// SearchSubscriptionsOptions selects exact, case-sensitive matches before pagination.
type SearchSubscriptionsOptions struct {
	SubscriptionID, Topic, AfterSubscriptionID string
	PageSize                                   int32
}

func (i *Inbox) SearchSubscriptions(ctx context.Context, opts SearchSubscriptionsOptions) (SubscriptionPage, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.SearchSubscriptions, &wire.SearchSubscriptionsRequest{
		Namespace: i.role.namespace, AfterSubscriptionId: opts.AfterSubscriptionID, PageSize: opts.PageSize,
		SubscriptionId: opts.SubscriptionID, Topic: opts.Topic,
	})
	if err != nil {
		return SubscriptionPage{}, err
	}
	return subscriptionPage(reply.GetSubscriptions(), reply.GetNextAfterSubscriptionId()), nil
}

func subscriptionPage(items []*wire.SubscriptionSummary, next string) SubscriptionPage {
	subscriptions := make([]SubscriptionSummary, len(items))
	for n, sub := range items {
		subscriptions[n] = SubscriptionSummary{
			SubscriptionID: sub.GetSubscriptionId(), Topic: sub.GetTopic(), WorkloadID: sub.GetWorkloadId(),
			TopicOmitted: sub.GetTopicOmitted(), WorkloadIDOmitted: sub.GetWorkloadIdOmitted(),
		}
	}
	return SubscriptionPage{Subscriptions: subscriptions, NextAfterSubscriptionID: next}
}

func (i *Inbox) ListDeliveries(ctx context.Context, subscriptionID, afterDeliveryID string, pageSize int32) (DeliveryPage, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.ListDeliveries, &wire.ListDeliveriesRequest{
		Namespace: i.role.namespace, SubscriptionId: subscriptionID, AfterDeliveryId: afterDeliveryID, PageSize: pageSize,
	})
	if err != nil {
		return DeliveryPage{}, err
	}
	return deliveryPage(reply.GetDeliveries(), reply.GetNextAfterDeliveryId()), nil
}

// DeliveryState is the stored outcome, not a delivery's lease status.
type DeliveryState string

const (
	DeliveryPending  DeliveryState = "pending"
	DeliveryAcked    DeliveryState = "acked"
	DeliveryRejected DeliveryState = "rejected"
)

// SearchDeliveriesOptions selects exact matches within a subscription before pagination.
type SearchDeliveriesOptions struct {
	MessageID, AfterDeliveryID string
	State                      DeliveryState
	PageSize                   int32
}

func (i *Inbox) SearchDeliveries(ctx context.Context, subscriptionID string, opts SearchDeliveriesOptions) (DeliveryPage, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.SearchDeliveries, &wire.SearchDeliveriesRequest{
		Namespace: i.role.namespace, SubscriptionId: subscriptionID, AfterDeliveryId: opts.AfterDeliveryID, PageSize: opts.PageSize,
		MessageId: opts.MessageID, State: string(opts.State),
	})
	if err != nil {
		return DeliveryPage{}, err
	}
	return deliveryPage(reply.GetDeliveries(), reply.GetNextAfterDeliveryId()), nil
}

// ListPublicationDeliveries requires namespace operator access.
func (i *Inbox) ListPublicationDeliveries(ctx context.Context, messageID, afterDeliveryID string, pageSize int32) (PublicationDeliveryPage, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.ListPublicationDeliveries, &wire.ListPublicationDeliveriesRequest{
		Namespace: i.role.namespace, MessageId: messageID, AfterDeliveryId: afterDeliveryID, PageSize: pageSize,
	})
	if err != nil {
		return PublicationDeliveryPage{}, err
	}
	items := reply.GetDeliveries()
	page := PublicationDeliveryPage{Deliveries: make([]PublicationDeliverySummary, len(items)), NextAfterDeliveryID: reply.GetNextAfterDeliveryId()}
	for n, item := range items {
		page.Deliveries[n] = PublicationDeliverySummary{
			DeliveryID: item.GetDeliveryId(), SubscriptionID: item.GetSubscriptionId(),
			State: item.GetState(), SubscriptionIDOmitted: item.GetSubscriptionIdOmitted(),
		}
	}
	return page, nil
}

func deliveryPage(items []*wire.DeliverySummary, next string) DeliveryPage {
	deliveries := make([]DeliverySummary, len(items))
	for n, d := range items {
		deliveries[n] = deliverySummary(d)
	}
	return DeliveryPage{Deliveries: deliveries, NextAfterDeliveryID: next}
}

func (i *Inbox) GetDelivery(ctx context.Context, subscriptionID, deliveryID string) (*DeliveryDetail, error) {
	reply, err := unary(ctx, i.role, wire.NewInboxServiceClient, wire.InboxServiceClient.GetDelivery, &wire.GetDeliveryRequest{
		Namespace: i.role.namespace, SubscriptionId: subscriptionID, DeliveryId: deliveryID,
	})
	if err != nil {
		return nil, err
	}
	d := reply.GetDelivery()
	if d == nil {
		return nil, status.Error(codes.Internal, "Inbox response omitted the delivery summary")
	}
	return &DeliveryDetail{
		Delivery: deliverySummary(d), PayloadPreview: reply.GetPayloadPreview(), PayloadTruncated: reply.GetPayloadTruncated(),
		RejectionReason: reply.GetRejectionReason(), RejectionReasonOmitted: reply.GetRejectionReasonOmitted(),
	}, nil
}

func deliverySummary(d *wire.DeliverySummary) DeliverySummary {
	return DeliverySummary{
		DeliveryID: d.GetDeliveryId(), MessageID: d.GetMessageId(), PublisherSubjectID: d.GetPublisherSubjectId(),
		PublisherKind: d.GetPublisherKind(), State: d.GetState(), MessageIDOmitted: d.GetMessageIdOmitted(),
		PublisherSubjectIDOmitted: d.GetPublisherSubjectIdOmitted(),
	}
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
