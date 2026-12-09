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
	svc *inbox.Service
}

const (
	maxInboxClaimBytes          = 4 << 20 // gRPC default receive limit
	maxInboxSubscriptionIDBytes = 1024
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
	return &inboxv1.PublishResponse{}, inboxError(err)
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
		PublisherTenantId: item.Publisher.Namespace, PublisherSubjectId: item.Publisher.SubjectID,
		PublisherKind: string(item.Publisher.Kind), Payload: item.Payload,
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

const (
	expectedInboxTenant   = "x-agent-board-expected-tenant-bin"
	expectedInboxWorkload = "x-agent-board-expected-workload-bin"
)

func inboxLeaseActor(ctx context.Context) (identity.Actor, error) {
	actor, err := actorFrom(ctx)
	if err != nil {
		return identity.Actor{}, err
	}
	tenant := metadata.ValueFromIncomingContext(ctx, expectedInboxTenant)
	workload := metadata.ValueFromIncomingContext(ctx, expectedInboxWorkload)
	if len(tenant) == 0 && len(workload) == 0 {
		return actor, nil
	}
	if actor.Kind != identity.Workload || len(tenant) != 1 || len(workload) != 1 ||
		tenant[0] != actor.Namespace || workload[0] != actor.SubjectID {
		return identity.Actor{}, status.Error(codes.PermissionDenied, "Inbox workload credential mismatch")
	}
	return actor, nil
}

func inboxError(err error) error {
	return publicError(err,
		errorCode{inbox.ErrInvalidArgument, codes.InvalidArgument}, errorCode{inbox.ErrPermissionDenied, codes.PermissionDenied},
		errorCode{inbox.ErrNotFound, codes.NotFound}, errorCode{inbox.ErrConflict, codes.AlreadyExists},
		errorCode{inbox.ErrStaleLease, codes.FailedPrecondition})
}

func protoLease(value execution.Lease) *inboxv1.Lease {
	return &inboxv1.Lease{SubscriptionId: value.SubscriptionID, DeliveryId: value.DeliveryID, Token: value.Token, ExpiresAt: optionalTime(value.ExpiresAt)}
}

func fromProtoLease(value *inboxv1.Lease) (execution.Lease, error) {
	if value == nil {
		return execution.Lease{}, status.Error(codes.InvalidArgument, "lease required")
	}
	expires, err := incomingTime(value.GetExpiresAt())
	return execution.Lease{SubscriptionID: value.GetSubscriptionId(), DeliveryID: value.GetDeliveryId(), Token: value.GetToken(), ExpiresAt: expires}, err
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
	response, err := b.client.Claim(ctx, &inboxv1.ClaimRequest{SubscriptionId: subscription}, grpc.Trailer(&trailer))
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
		Publisher:            identity.Actor{Namespace: delivery.GetPublisherTenantId(), Principal: identity.Principal{SubjectID: delivery.GetPublisherSubjectId(), Kind: identity.Kind(delivery.GetPublisherKind())}},
	}, true, nil
}

func singleTraceparent(values []string) string {
	if len(values) == 1 && tracecontext.Parse(values[0]).IsValid() {
		return values[0]
	}
	return ""
}
func (b remoteInbox) Ack(ctx context.Context, lease execution.Lease) error {
	_, err := b.client.Ack(b.outgoing(ctx), &inboxv1.AckRequest{Lease: protoLease(lease)})
	return mapRemoteLease(err)
}
func (b remoteInbox) Reject(ctx context.Context, lease execution.Lease, reason string) error {
	_, err := b.client.Reject(b.outgoing(ctx), &inboxv1.RejectRequest{Lease: protoLease(lease), Reason: reason})
	return mapRemoteLease(err)
}

func (b remoteInbox) outgoing(ctx context.Context) context.Context {
	ctx = outgoingCredential(ctx, b.token)
	headers, _ := metadata.FromOutgoingContext(ctx)
	headers.Set(expectedInboxTenant, b.expected.Namespace)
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
