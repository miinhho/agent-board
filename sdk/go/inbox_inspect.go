package agentboard

import (
	"context"

	wire "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
