package app

import (
	"context"
	"errors"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type inboxRPC struct {
	inboxv1.UnimplementedInboxServiceServer
	svc       *inbox.Service
	admission inboxAuthority
}

const (
	maxInboxClaimBytes          = 4 << 20 // gRPC default receive limit
	maxInboxSubscriptionIDBytes = inbox.MaxSubscriptionIDBytes
	wantInboxTraceparent        = "agent-board-want-publisher-traceparent"
	inboxPublisherTraceparent   = "agent-board-publisher-traceparent"
)

func (r *inboxRPC) Publish(ctx context.Context, request *inboxv1.PublishRequest) (*inboxv1.PublishResponse, error) {
	actor, err := actorFrom(ctx)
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
		PublisherTraceparent: singleTraceparent(metadata.ValueFromIncomingContext(ctx, tracecontext.Header)),
	})
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.PublishResponse{Receipt: &inboxv1.PublicationReceipt{MessageId: request.GetMessageId()}}, nil
}

func (r *inboxRPC) Subscribe(ctx context.Context, request *inboxv1.SubscribeRequest) (*inboxv1.SubscribeResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	if len(request.GetSubscriptionId()) > maxInboxSubscriptionIDBytes {
		return nil, status.Error(codes.InvalidArgument, "Inbox subscription ID exceeds 1024 bytes")
	}
	err = r.svc.Subscribe(ctx, actor, inbox.SubscribeRequest{Topic: request.GetTopic(), SubscriptionID: request.GetSubscriptionId()})
	return &inboxv1.SubscribeResponse{}, inboxError(err)
}

func (r *inboxRPC) RegisterSubscription(ctx context.Context, request *inboxv1.RegisterSubscriptionRequest) (*inboxv1.RegisterSubscriptionResponse, error) {
	req := inbox.SubscribeRequest{Topic: request.GetTopic(), SubscriptionID: request.GetSubscriptionId()}
	var err error
	if r.admission != nil {
		owner, decisionErr := inboxDecision(ctx, func(call context.Context, bearer string) (identity.Actor, error) {
			return r.admission.AdmitInboxRegistration(call, bearer, request.GetNamespace(), request.GetWorkloadId())
		})
		if decisionErr != nil {
			return nil, decisionErr
		}
		if owner.Namespace != request.GetNamespace() || owner.SubjectID != request.GetWorkloadId() || owner.Kind != identity.Workload {
			return nil, status.Error(codes.Unavailable, "Inbox Access registration decision mismatch")
		}
		ctx = context.WithValue(ctx, inboxDecisionKey{}, inboxRequestAdmission{actor: owner})
		err = r.svc.RegisterAdmittedSubscription(ctx, owner, req)
	} else {
		actor, actorErr := actorFrom(ctx)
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

func (r *inboxRPC) ListSubscriptions(ctx context.Context, request *inboxv1.ListSubscriptionsRequest) (*inboxv1.ListSubscriptionsResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.ListSubscriptions(ctx, actor, request.GetAfterSubscriptionId(), int(request.GetPageSize()))
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.ListSubscriptionsResponse{Subscriptions: protoSubscriptionSummaries(items), NextAfterSubscriptionId: next}, nil
}

func (r *inboxRPC) SearchSubscriptions(ctx context.Context, request *inboxv1.SearchSubscriptionsRequest) (*inboxv1.SearchSubscriptionsResponse, error) {
	actor, err := actorFrom(ctx)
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

func (r *inboxRPC) ListDeliveries(ctx context.Context, request *inboxv1.ListDeliveriesRequest) (*inboxv1.ListDeliveriesResponse, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	items, next, err := r.svc.ListDeliveries(ctx, actor, request.GetSubscriptionId(), request.GetAfterDeliveryId(), int(request.GetPageSize()))
	if err != nil {
		return nil, inboxError(err)
	}
	return &inboxv1.ListDeliveriesResponse{Deliveries: protoDeliverySummaries(items), NextAfterDeliveryId: next}, nil
}

func (r *inboxRPC) SearchDeliveries(ctx context.Context, request *inboxv1.SearchDeliveriesRequest) (*inboxv1.SearchDeliveriesResponse, error) {
	actor, err := actorFrom(ctx)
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

func (r *inboxRPC) ListPublicationDeliveries(ctx context.Context, request *inboxv1.ListPublicationDeliveriesRequest) (*inboxv1.ListPublicationDeliveriesResponse, error) {
	actor, err := actorFrom(ctx)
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

func (r *inboxRPC) GetDelivery(ctx context.Context, request *inboxv1.GetDeliveryRequest) (*inboxv1.GetDeliveryResponse, error) {
	actor, err := actorFrom(ctx)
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

func (r *inboxRPC) Claim(ctx context.Context, request *inboxv1.ClaimRequest) (*inboxv1.ClaimResponse, error) {
	actor, err := inboxLeaseActor(ctx)
	if err != nil {
		return nil, err
	}
	item, found, err := r.svc.Claim(ctx, actor, request.GetSubscriptionId())
	if err != nil || !found {
		return &inboxv1.ClaimResponse{}, inboxError(err)
	}
	if want := metadata.ValueFromIncomingContext(ctx, wantInboxTraceparent); len(want) == 1 && want[0] == "1" && item.PublisherTraceparent != "" {
		_ = grpc.SetTrailer(ctx, metadata.Pairs(inboxPublisherTraceparent, item.PublisherTraceparent))
	}
	return &inboxv1.ClaimResponse{Delivery: &inboxv1.Delivery{
		Lease: protoLease(execution.Lease(item.Lease)), MessageId: item.MessageID,
		PublisherSubjectId: item.Publisher.SubjectID,
		PublisherKind:      string(item.Publisher.Kind), Payload: item.Payload,
	}}, nil
}

func (r *inboxRPC) Ack(ctx context.Context, request *inboxv1.AckRequest) (*inboxv1.AckResponse, error) {
	actor, err := inboxLeaseActor(ctx)
	if err != nil {
		return nil, err
	}
	lease, err := fromProtoLease(request.GetLease())
	if err != nil {
		return nil, err
	}
	return &inboxv1.AckResponse{}, inboxError(r.svc.Ack(ctx, actor, inbox.Lease(lease)))
}

func (r *inboxRPC) Reject(ctx context.Context, request *inboxv1.RejectRequest) (*inboxv1.RejectResponse, error) {
	actor, err := inboxLeaseActor(ctx)
	if err != nil {
		return nil, err
	}
	lease, err := fromProtoLease(request.GetLease())
	if err != nil {
		return nil, err
	}
	return &inboxv1.RejectResponse{}, inboxError(r.svc.Reject(ctx, actor, inbox.Lease(lease), request.GetReason()))
}

const expectedInboxWorkload = "x-agent-board-expected-workload-bin"

func inboxLeaseActor(ctx context.Context) (identity.Actor, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return identity.Actor{}, err
	}
	workload := metadata.ValueFromIncomingContext(ctx, expectedInboxWorkload)
	if len(workload) == 0 {
		return actor, nil
	}
	if actor.Kind != identity.Workload || len(workload) != 1 || workload[0] != actor.SubjectID {
		return identity.Actor{}, status.Error(codes.PermissionDenied, "Inbox workload credential mismatch")
	}
	return actor, nil
}

func inboxError(err error) error {
	return publicError(err,
		errorCode{inbox.ErrInvalidArgument, codes.InvalidArgument}, errorCode{inbox.ErrPermissionDenied, codes.PermissionDenied},
		errorCode{inbox.ErrNotFound, codes.NotFound}, errorCode{inbox.ErrConflict, codes.AlreadyExists},
		errorCode{inbox.ErrStaleLease, codes.FailedPrecondition}, errorCode{inbox.ErrPublicationNotFound, codes.NotFound})
}

func inboxSearchError(err error) error {
	if errors.Is(err, inbox.ErrInvalidCursor) {
		return status.Error(codes.InvalidArgument, "invalid inbox cursor")
	}
	return inboxError(err)
}

func protoLease(value execution.Lease) *inboxv1.Lease {
	return &inboxv1.Lease{Namespace: value.Namespace, SubscriptionId: value.SubscriptionID, DeliveryId: value.DeliveryID, Token: value.Token, ExpiresAt: optionalTime(value.ExpiresAt)}
}

func fromProtoLease(value *inboxv1.Lease) (execution.Lease, error) {
	if value == nil {
		return execution.Lease{}, status.Error(codes.InvalidArgument, "lease required")
	}
	expires, err := incomingTime(value.GetExpiresAt())
	return execution.Lease{Namespace: value.GetNamespace(), SubscriptionID: value.GetSubscriptionId(), DeliveryID: value.GetDeliveryId(), Token: value.GetToken(), ExpiresAt: expires}, err
}

type localInbox struct {
	svc   *inbox.Service
	actor identity.Actor
}

func (b localInbox) Claim(ctx context.Context, subscription string) (execution.Delivery, bool, error) {
	item, found, err := b.svc.Claim(ctx, b.actor, subscription)
	if err != nil || !found {
		return execution.Delivery{}, false, err
	}
	return execution.Delivery{Lease: execution.Lease(item.Lease), MessageID: item.MessageID, Publisher: item.Publisher,
		Payload: item.Payload, PublisherTraceparent: item.PublisherTraceparent}, true, nil
}
func (b localInbox) Ack(ctx context.Context, lease execution.Lease) error {
	return mapLocalLease(b.svc.Ack(ctx, b.actor, inbox.Lease(lease)))
}
func (b localInbox) Reject(ctx context.Context, lease execution.Lease, reason string) error {
	return mapLocalLease(b.svc.Reject(ctx, b.actor, inbox.Lease(lease), reason))
}
func mapLocalLease(err error) error {
	if errors.Is(err, inbox.ErrStaleLease) {
		return execution.ErrStaleLease
	}
	return err
}

type remoteInbox struct {
	client   inboxv1.InboxServiceClient
	token    string
	expected identity.Actor
}

func (b remoteInbox) Claim(ctx context.Context, subscription string) (execution.Delivery, bool, error) {
	var trailer metadata.MD
	ctx = metadata.AppendToOutgoingContext(b.outgoing(ctx), wantInboxTraceparent, "1")
	response, err := b.client.Claim(ctx, &inboxv1.ClaimRequest{Namespace: b.expected.Namespace, SubscriptionId: subscription}, grpc.Trailer(&trailer))
	if err != nil || response.GetDelivery() == nil {
		return execution.Delivery{}, false, err
	}
	delivery := response.GetDelivery()
	lease, err := fromProtoLease(delivery.GetLease())
	if err != nil {
		return execution.Delivery{}, false, err
	}
	return execution.Delivery{
		Lease: lease, MessageID: delivery.GetMessageId(), Payload: delivery.GetPayload(),
		PublisherTraceparent: singleTraceparent(trailer.Get(inboxPublisherTraceparent)),
		Publisher:            identity.Principal{SubjectID: delivery.GetPublisherSubjectId(), Kind: identity.Kind(delivery.GetPublisherKind())},
	}, true, nil
}

func singleTraceparent(values []string) string {
	if len(values) == 1 && tracecontext.Parse(values[0]).IsValid() {
		return values[0]
	}
	return ""
}
func (b remoteInbox) Ack(ctx context.Context, lease execution.Lease) error {
	_, err := b.client.Ack(b.outgoing(ctx), &inboxv1.AckRequest{Namespace: b.expected.Namespace, Lease: protoLease(lease)})
	return mapRemoteLease(err)
}
func (b remoteInbox) Reject(ctx context.Context, lease execution.Lease, reason string) error {
	_, err := b.client.Reject(b.outgoing(ctx), &inboxv1.RejectRequest{Namespace: b.expected.Namespace, Lease: protoLease(lease), Reason: reason})
	return mapRemoteLease(err)
}

func (b remoteInbox) outgoing(ctx context.Context) context.Context {
	ctx = outgoingCredential(ctx, b.token)
	headers, _ := metadata.FromOutgoingContext(ctx)
	headers.Set(expectedInboxWorkload, b.expected.SubjectID)
	return metadata.NewOutgoingContext(ctx, headers)
}
func mapRemoteLease(err error) error {
	if status.Code(err) == codes.FailedPrecondition {
		return execution.ErrStaleLease
	}
	return err
}

func outgoingCredential(ctx context.Context, token string) context.Context {
	headers, _ := metadata.FromOutgoingContext(ctx)
	if headers == nil {
		headers = metadata.MD{}
	}
	headers.Set("authorization", "Bearer "+token)
	return metadata.NewOutgoingContext(ctx, headers)
}
