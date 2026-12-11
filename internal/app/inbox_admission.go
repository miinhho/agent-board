package app

import (
	"context"
	"crypto/tls"
	"errors"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type inboxAuthority interface {
	AuthorityID() string
	AdmitInbox(context.Context, string, string) (access.InboxAdmission, error)
	GetInboxCaller(context.Context, string) (access.InboxCaller, error)
	ListInboxWorkloads(context.Context, string, string, access.PageRequest[string]) (access.Page[string, string], error)
	AdmitInboxRegistration(context.Context, string, string, string) (identity.Actor, error)
}

type inboxDecisionKey struct{}

type inboxRequestAdmission struct {
	actor    identity.Actor
	operator bool
}

func inboxAdmissionForActor(ctx context.Context, actor identity.Actor) (admitted, operator bool) {
	decision, ok := ctx.Value(inboxDecisionKey{}).(inboxRequestAdmission)
	match := ok && decision.actor == actor
	return match, match && decision.operator
}

// The selected Inbox receiver neither registers neighboring roles nor accepts
// legacy auth middleware. Startup owns the store and authority lifetimes.
func newSelectedInboxServer(tlsConfig *tls.Config, store inbox.Store, duration time.Duration, authorityID string, source inboxAuthority, opts ...grpc.ServerOption) (*grpc.Server, *inbox.Service, error) {
	if tlsConfig == nil || authorityID == "" || source == nil || source.AuthorityID() != authorityID {
		return nil, nil, errors.New("selected Inbox requires TLS and its pinned Access authority")
	}
	svc, err := inbox.NewLiveService(store, duration, inboxAdmissionForActor)
	if err != nil {
		return nil, nil, err
	}
	admission := selectedInboxAdmission{source: source, authority: authorityID}
	server := roleGRPC(tlsConfig, append(opts, grpc.WaitForHandlers(true), grpc.UnaryInterceptor(admission.unary), grpc.StreamInterceptor(inboxHealthStream))...)
	inboxv1.RegisterInboxServiceServer(server, &inboxRPC{svc: svc, admission: source})
	accessv1.RegisterAccessServiceServer(server, admission)
	healthpb.RegisterHealthServer(server, health.NewServer())
	return server, svc, nil
}

type selectedInboxAdmission struct {
	accessv1.UnimplementedAccessServiceServer
	source    inboxAuthority
	authority string
}

func (a selectedInboxAdmission) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	caller, err := inboxDecision(ctx, a.source.GetInboxCaller)
	if err != nil {
		return nil, err
	}
	if caller.AuthorityID != a.authority || !caller.Principal.Valid() {
		return nil, status.Error(codes.Unavailable, "Inbox Access authority mismatch")
	}
	return &accessv1.GetCallerResponse{SubjectId: caller.Principal.SubjectID, PrincipalKind: string(caller.Principal.Kind),
		AuthorityId: caller.AuthorityID, Namespaces: caller.Namespaces}, nil
}

func (a selectedInboxAdmission) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	switch info.FullMethod {
	case healthpb.Health_Check_FullMethodName, healthpb.Health_List_FullMethodName,
		accessv1.AccessService_GetCaller_FullMethodName, inboxv1.InboxService_ListSubscriptionWorkloads_FullMethodName,
		inboxv1.InboxService_RegisterSubscription_FullMethodName:
		return next(ctx, req)
	case inboxv1.InboxService_Publish_FullMethodName, inboxv1.InboxService_Subscribe_FullMethodName,
		inboxv1.InboxService_Claim_FullMethodName, inboxv1.InboxService_Ack_FullMethodName, inboxv1.InboxService_Reject_FullMethodName,
		inboxv1.InboxService_ListSubscriptions_FullMethodName, inboxv1.InboxService_SearchSubscriptions_FullMethodName,
		inboxv1.InboxService_ListDeliveries_FullMethodName, inboxv1.InboxService_SearchDeliveries_FullMethodName,
		inboxv1.InboxService_GetDelivery_FullMethodName, inboxv1.InboxService_ListPublicationDeliveries_FullMethodName:
		namespace := req.(interface{ GetNamespace() string }).GetNamespace()
		token, err := admissionBearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
		if err != nil {
			return nil, err
		}
		scoped, _, err := a.admitScope(ctx, token, namespace)
		if err != nil {
			return nil, err
		}
		return next(scoped, req)
	default:
		return nil, status.Error(codes.Unimplemented, "unsupported selected Inbox operation")
	}
}

func (a selectedInboxAdmission) admitScope(ctx context.Context, bearer, namespace string) (context.Context, identity.Actor, error) {
	call, cancel := context.WithTimeout(ctx, admissionTimeout)
	defer cancel()
	decision, err := a.source.AdmitInbox(call, bearer, namespace)
	if err != nil || call.Err() != nil {
		return nil, identity.Actor{}, inboxAdmissionError(ctx, err)
	}
	if decision.AuthorityID != a.authority || decision.Actor.Namespace != namespace || !identity.ValidNamespace(namespace) ||
		!decision.Actor.Valid() || (decision.Role != access.Member && decision.Role != access.Operator) {
		return nil, identity.Actor{}, status.Error(codes.Unavailable, "Inbox Access decision mismatch")
	}
	ctx = context.WithValue(ctx, inboxDecisionKey{}, inboxRequestAdmission{actor: decision.Actor, operator: decision.Role == access.Operator})
	return context.WithValue(ctx, actorKey{}, decision.Actor), decision.Actor, nil
}

func inboxHealthStream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	if info.FullMethod == healthpb.Health_Watch_FullMethodName {
		return next(srv, stream)
	}
	return status.Error(codes.Unimplemented, "unsupported selected Inbox stream")
}

func (r *inboxRPC) ListSubscriptionWorkloads(ctx context.Context, request *inboxv1.ListSubscriptionWorkloadsRequest) (*inboxv1.ListSubscriptionWorkloadsResponse, error) {
	if r.admission == nil {
		return nil, status.Error(codes.Unimplemented, "Inbox workload selection requires an Access authority")
	}
	page, err := inboxDecision(ctx, func(call context.Context, bearer string) (access.Page[string, string], error) {
		return r.admission.ListInboxWorkloads(call, bearer, request.GetNamespace(), access.PageRequest[string]{After: request.GetPageToken(), Size: int(request.GetPageSize())})
	})
	if err != nil {
		return nil, err
	}
	return &inboxv1.ListSubscriptionWorkloadsResponse{WorkloadIds: page.Items, NextPageToken: page.Next}, nil
}

func inboxDecision[T any](ctx context.Context, decide func(context.Context, string) (T, error)) (T, error) {
	var zero T
	bearer, err := admissionBearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return zero, err
	}
	call, cancel := context.WithTimeout(ctx, admissionTimeout)
	defer cancel()
	result, err := decide(call, bearer)
	if err == nil && call.Err() == nil {
		return result, nil
	}
	return zero, inboxAdmissionError(ctx, err)
}

func inboxAdmissionError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	switch {
	case errors.Is(err, access.ErrUnauthenticated) || status.Code(err) == codes.Unauthenticated:
		return status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	case errors.Is(err, access.ErrPermissionDenied) || status.Code(err) == codes.PermissionDenied:
		return status.Error(codes.PermissionDenied, "Inbox access denied")
	case errors.Is(err, access.ErrInvalidArgument) || status.Code(err) == codes.InvalidArgument:
		return status.Error(codes.InvalidArgument, "invalid Inbox request")
	default:
		return status.Error(codes.Unavailable, "Inbox Access authority unavailable")
	}
}
