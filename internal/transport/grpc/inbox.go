package grpctransport

import (
	"context"
	"errors"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/rpcwire"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type InboxServer struct {
	inboxv1.UnimplementedInboxServiceServer
	svc       *inbox.Service
	admission InboxAuthority
}

const (
	maxInboxClaimBytes          = 4 << 20 // gRPC default receive limit
	maxInboxSubscriptionIDBytes = inbox.MaxSubscriptionIDBytes
	InboxWantTraceparent        = "agent-board-want-publisher-traceparent"
	InboxPublisherTraceparent   = "agent-board-publisher-traceparent"
)

func (r *InboxServer) Publish(ctx context.Context, request *inboxv1.PublishRequest) (*inboxv1.PublishResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	// A claim adds the subscription, verified publisher, lease IDs, and protobuf framing.
	const leaseAndFramingBytes = 128
	if len(request.GetPayload())+len(request.GetMessageId())+len(actor.Namespace)+len(actor.SubjectID)+len(actor.Kind) >
		maxInboxClaimBytes-maxInboxSubscriptionIDBytes-leaseAndFramingBytes {
		return nil, status.Error(codes.ResourceExhausted, "publication exceeds Inbox delivery limit")
	}
	err = r.svc.Publish(ctx, actor, inbox.PublishRequest{
		Topic: request.GetTopic(), MessageID: request.GetMessageId(), Payload: request.GetPayload(),
		PublisherTraceparent: SingleInboxTraceparent(metadata.ValueFromIncomingContext(ctx, tracecontext.Header)),
	})
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.PublishResponse{Receipt: &inboxv1.PublicationReceipt{MessageId: request.GetMessageId()}}, nil
}

func (r *InboxServer) Subscribe(ctx context.Context, request *inboxv1.SubscribeRequest) (*inboxv1.SubscribeResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	if len(request.GetSubscriptionId()) > maxInboxSubscriptionIDBytes {
		return nil, status.Error(codes.InvalidArgument, "Inbox subscription ID exceeds 1024 bytes")
	}
	err = r.svc.Subscribe(ctx, actor, inbox.SubscribeRequest{Topic: request.GetTopic(), SubscriptionID: request.GetSubscriptionId()})
	return &inboxv1.SubscribeResponse{}, inboxError(err)
}

func (r *InboxServer) RegisterSubscription(ctx context.Context, request *inboxv1.RegisterSubscriptionRequest) (*inboxv1.RegisterSubscriptionResponse, error) {
	req := inbox.SubscribeRequest{Topic: request.GetTopic(), SubscriptionID: request.GetSubscriptionId()}
	var err error
	if r.admission != nil {
		bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
		if err != nil {
			return nil, err
		}
		if err := r.svc.RegisterLiveSubscription(ctx, bearer, request.GetNamespace(), request.GetWorkloadId(), req); err != nil {
			return nil, inboxError(err)
		}
	} else {
		actor, actorErr := rpcauth.Actor(ctx)
		if actorErr != nil {
			return nil, actorErr
		}
		err = r.svc.RegisterSubscription(ctx, actor, req, request.GetWorkloadId())
	}
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.RegisterSubscriptionResponse{Receipt: &inboxv1.SubscriptionReceipt{SubscriptionId: request.GetSubscriptionId()}}, nil
}

func (r *InboxServer) ListSubscriptions(ctx context.Context, request *inboxv1.ListSubscriptionsRequest) (*inboxv1.ListSubscriptionsResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.ListSubscriptions(ctx, actor, request.GetAfterSubscriptionId(), int(request.GetPageSize()))
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.ListSubscriptionsResponse{Subscriptions: protoSubscriptionSummaries(items), NextAfterSubscriptionId: next}, nil
}

func (r *InboxServer) SearchSubscriptions(ctx context.Context, request *inboxv1.SearchSubscriptionsRequest) (*inboxv1.SearchSubscriptionsResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.SearchSubscriptions(ctx, actor, request.GetAfterSubscriptionId(), int(request.GetPageSize()), inbox.SubscriptionFilter{
		ID: request.GetSubscriptionId(), Topic: request.GetTopic(),
	})
	if err != nil {
		return nil, inboxSearchError(err)
	}
	return &inboxv1.SearchSubscriptionsResponse{Subscriptions: protoSubscriptionSummaries(items), NextAfterSubscriptionId: next}, nil
}

func protoSubscriptionSummaries(items []inbox.SubscriptionSummary) []*inboxv1.SubscriptionSummary {
	subscriptions := make([]*inboxv1.SubscriptionSummary, len(items))
	for i, item := range items {
		subscriptions[i] = &inboxv1.SubscriptionSummary{
			SubscriptionId: item.ID, Topic: item.Topic, WorkloadId: item.WorkloadID,
			TopicOmitted: item.TopicOmitted, WorkloadIdOmitted: item.WorkloadIDOmitted,
		}
	}
	return subscriptions
}

func (r *InboxServer) ListDeliveries(ctx context.Context, request *inboxv1.ListDeliveriesRequest) (*inboxv1.ListDeliveriesResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.ListDeliveries(ctx, actor, request.GetSubscriptionId(), request.GetAfterDeliveryId(), int(request.GetPageSize()))
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.ListDeliveriesResponse{Deliveries: protoDeliverySummaries(items), NextAfterDeliveryId: next}, nil
}

func (r *InboxServer) SearchDeliveries(ctx context.Context, request *inboxv1.SearchDeliveriesRequest) (*inboxv1.SearchDeliveriesResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.SearchDeliveries(ctx, actor, request.GetSubscriptionId(), request.GetAfterDeliveryId(), int(request.GetPageSize()), inbox.DeliveryFilter{
		MessageID: request.GetMessageId(), State: request.GetState(),
	})
	if err != nil {
		return nil, inboxSearchError(err)
	}
	return &inboxv1.SearchDeliveriesResponse{Deliveries: protoDeliverySummaries(items), NextAfterDeliveryId: next}, nil
}

func (r *InboxServer) ListPublicationDeliveries(ctx context.Context, request *inboxv1.ListPublicationDeliveriesRequest) (*inboxv1.ListPublicationDeliveriesResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.ListPublicationDeliveries(ctx, actor, request.GetMessageId(), request.GetAfterDeliveryId(), int(request.GetPageSize()))
	if err != nil {
		return nil, inboxSearchError(err)
	}
	deliveries := make([]*inboxv1.PublicationDeliverySummary, len(items))
	for i, item := range items {
		deliveries[i] = &inboxv1.PublicationDeliverySummary{
			DeliveryId: item.ID, SubscriptionId: item.SubscriptionID, State: item.State, SubscriptionIdOmitted: item.SubscriptionIDOmitted,
		}
	}
	return &inboxv1.ListPublicationDeliveriesResponse{Deliveries: deliveries, NextAfterDeliveryId: next}, nil
}

func protoDeliverySummaries(items []inbox.DeliverySummary) []*inboxv1.DeliverySummary {
	deliveries := make([]*inboxv1.DeliverySummary, len(items))
	for i, item := range items {
		deliveries[i] = protoDeliverySummary(item)
	}
	return deliveries
}

func (r *InboxServer) GetDelivery(ctx context.Context, request *inboxv1.GetDeliveryRequest) (*inboxv1.GetDeliveryResponse, error) {
	actor, err := r.actor(ctx)
	if err != nil {
		return nil, err
	}
	item, err := r.svc.GetDelivery(ctx, actor, request.GetSubscriptionId(), request.GetDeliveryId())
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.GetDeliveryResponse{
		Delivery: protoDeliverySummary(item.DeliverySummary), PayloadPreview: item.PayloadPreview, PayloadTruncated: item.PayloadTruncated,
		RejectionReason: item.RejectionReason, RejectionReasonOmitted: item.RejectionReasonOmitted,
	}, nil
}

func protoDeliverySummary(value inbox.DeliverySummary) *inboxv1.DeliverySummary {
	return &inboxv1.DeliverySummary{
		DeliveryId: value.ID, MessageId: value.MessageID, State: value.State,
		PublisherSubjectId: value.Publisher.SubjectID, PublisherKind: string(value.Publisher.Kind),
		MessageIdOmitted: value.MessageIDOmitted, PublisherSubjectIdOmitted: value.PublisherIDOmitted,
	}
}

func (r *InboxServer) Claim(ctx context.Context, request *inboxv1.ClaimRequest) (*inboxv1.ClaimResponse, error) {
	consumer, err := r.deliveryConsumer(ctx, request.GetNamespace())
	if err != nil {
		return nil, err
	}
	item, found, err := consumer.Claim(request.GetSubscriptionId())
	if err != nil || !found {
		return &inboxv1.ClaimResponse{}, inboxError(err)
	}
	if want := metadata.ValueFromIncomingContext(ctx, InboxWantTraceparent); len(want) == 1 && want[0] == "1" && item.PublisherTraceparent != "" {
		_ = grpc.SetTrailer(ctx, metadata.Pairs(InboxPublisherTraceparent, item.PublisherTraceparent))
	}
	return &inboxv1.ClaimResponse{Delivery: &inboxv1.Delivery{
		Lease: EncodeInboxLease(item.Lease), MessageId: item.MessageID,
		PublisherSubjectId: item.Publisher.SubjectID,
		PublisherKind:      string(item.Publisher.Kind), Payload: item.Payload,
	}}, nil
}

func (r *InboxServer) Ack(ctx context.Context, request *inboxv1.AckRequest) (*inboxv1.AckResponse, error) {
	consumer, err := r.deliveryConsumer(ctx, request.GetNamespace())
	if err != nil {
		return nil, err
	}
	lease, err := DecodeInboxLease(request.GetLease())
	if err != nil {
		return nil, err
	}
	return &inboxv1.AckResponse{}, inboxError(consumer.Ack(lease))
}

func (r *InboxServer) Reject(ctx context.Context, request *inboxv1.RejectRequest) (*inboxv1.RejectResponse, error) {
	consumer, err := r.deliveryConsumer(ctx, request.GetNamespace())
	if err != nil {
		return nil, err
	}
	lease, err := DecodeInboxLease(request.GetLease())
	if err != nil {
		return nil, err
	}
	return &inboxv1.RejectResponse{}, inboxError(consumer.Reject(lease, request.GetReason()))
}

func (r *InboxServer) actor(ctx context.Context) (identity.Actor, error) {
	if r.admission == nil {
		return rpcauth.Actor(ctx)
	}
	actor, err := r.svc.AdmittedActor(ctx)
	return actor, inboxError(err)
}

const InboxExpectedWorkload = "x-agent-board-expected-workload-bin"

func (r *InboxServer) deliveryConsumer(ctx context.Context, namespace string) (inbox.DeliveryConsumer, error) {
	caller := inbox.DeliveryCaller{Namespace: namespace}
	var err error
	if r.admission == nil {
		caller.Authenticated, err = rpcauth.Actor(ctx)
	} else {
		caller.Bearer, err = rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	}
	if err != nil {
		return inbox.DeliveryConsumer{}, err
	}
	workloads := metadata.ValueFromIncomingContext(ctx, InboxExpectedWorkload)
	if len(workloads) != 0 {
		caller.Expected.Kind = identity.Workload
		if len(workloads) == 1 {
			caller.Expected.SubjectID = workloads[0]
		}
	}
	consumer, err := r.svc.Delivery(ctx, caller)
	return consumer, inboxError(err)
}

func inboxError(err error) error {
	return rpcwire.PublicError(err,
		rpcwire.ErrorCode{Err: auth.ErrUnauthenticated, Code: codes.Unauthenticated},
		rpcwire.ErrorCode{Err: inbox.ErrAuthorityUnavailable, Code: codes.Unavailable},
		rpcwire.ErrorCode{Err: inbox.ErrConsumerMismatch, Code: codes.PermissionDenied},
		rpcwire.ErrorCode{Err: inbox.ErrInvalidArgument, Code: codes.InvalidArgument}, rpcwire.ErrorCode{Err: inbox.ErrPermissionDenied, Code: codes.PermissionDenied},
		rpcwire.ErrorCode{Err: inbox.ErrNotFound, Code: codes.NotFound}, rpcwire.ErrorCode{Err: inbox.ErrConflict, Code: codes.AlreadyExists},
		rpcwire.ErrorCode{Err: inbox.ErrStaleLease, Code: codes.FailedPrecondition}, rpcwire.ErrorCode{Err: inbox.ErrPublicationNotFound, Code: codes.NotFound})
}

func inboxSearchError(err error) error {
	if errors.Is(err, inbox.ErrInvalidCursor) {
		return status.Error(codes.InvalidArgument, "invalid inbox cursor")
	}
	return inboxError(err)
}

func EncodeInboxLease(value inbox.Lease) *inboxv1.Lease {
	return &inboxv1.Lease{Namespace: value.Namespace, SubscriptionId: value.SubscriptionID, DeliveryId: value.DeliveryID, Token: value.Token, ExpiresAt: rpcwire.OptionalTime(value.ExpiresAt)}
}

func DecodeInboxLease(value *inboxv1.Lease) (inbox.Lease, error) {
	if value == nil {
		return inbox.Lease{}, status.Error(codes.InvalidArgument, "lease required")
	}
	expires, err := rpcwire.IncomingTime(value.GetExpiresAt())
	return inbox.Lease{Namespace: value.GetNamespace(), SubscriptionID: value.GetSubscriptionId(), DeliveryID: value.GetDeliveryId(), Token: value.GetToken(), ExpiresAt: expires}, err
}

func SingleInboxTraceparent(values []string) string {
	if len(values) == 1 && tracecontext.Parse(values[0]).IsValid() {
		return values[0]
	}
	return ""
}

func NewConfiguredInbox(svc *inbox.Service) *InboxServer { return &InboxServer{svc: svc} }
