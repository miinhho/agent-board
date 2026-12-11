package grpctransport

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
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type InboxAuthority interface {
	AuthorityID() string
	AdmitInbox(context.Context, string, string) (access.InboxAdmission, error)
	GetInboxCaller(context.Context, string) (access.InboxCaller, error)
	ListInboxWorkloads(context.Context, string, string, access.PageRequest[string]) (access.Page[string, string], error)
	AdmitInboxRegistration(context.Context, string, string, string) (identity.Actor, error)
}

// The selected Inbox receiver neither registers neighboring roles nor accepts
// legacy auth middleware. Startup owns the store and authority lifetimes.
func NewInboxServer(tlsConfig *tls.Config, store inbox.Store, duration time.Duration, authorityID string, source InboxAuthority, opts ...grpc.ServerOption) (*grpc.Server, *inbox.Service, error) {
	if tlsConfig == nil || authorityID == "" || source == nil || source.AuthorityID() != authorityID {
		return nil, nil, errors.New("selected Inbox requires TLS and its pinned Access authority")
	}
	admission := inboxAdmission{source: source, authority: authorityID}
	svc, err := inbox.NewLiveService(store, duration, admission.resolveScope, admission.resolveRegistration)
	if err != nil {
		return nil, nil, err
	}
	admission.service = svc
	server := grpc.NewServer(append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)), grpc.WaitForHandlers(true), grpc.UnaryInterceptor(admission.unary), grpc.StreamInterceptor(inboxHealthStream))...)
	inboxv1.RegisterInboxServiceServer(server, &InboxServer{svc: svc, admission: source})
	accessv1.RegisterAccessServiceServer(server, admission)
	healthpb.RegisterHealthServer(server, health.NewServer())
	return server, svc, nil
}

type inboxAdmission struct {
	accessv1.UnimplementedAccessServiceServer
	source    InboxAuthority
	authority string
	service   *inbox.Service
}

func (a inboxAdmission) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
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

func (a inboxAdmission) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	switch info.FullMethod {
	case healthpb.Health_Check_FullMethodName, healthpb.Health_List_FullMethodName,
		accessv1.AccessService_GetCaller_FullMethodName, inboxv1.InboxService_ListSubscriptionWorkloads_FullMethodName,
		inboxv1.InboxService_RegisterSubscription_FullMethodName,
		inboxv1.InboxService_Claim_FullMethodName, inboxv1.InboxService_Ack_FullMethodName, inboxv1.InboxService_Reject_FullMethodName:
		return next(ctx, req)
	case inboxv1.InboxService_Publish_FullMethodName, inboxv1.InboxService_Subscribe_FullMethodName,
		inboxv1.InboxService_ListSubscriptions_FullMethodName, inboxv1.InboxService_SearchSubscriptions_FullMethodName,
		inboxv1.InboxService_ListDeliveries_FullMethodName, inboxv1.InboxService_SearchDeliveries_FullMethodName,
		inboxv1.InboxService_GetDelivery_FullMethodName, inboxv1.InboxService_ListPublicationDeliveries_FullMethodName:
		namespace := req.(interface{ GetNamespace() string }).GetNamespace()
		token, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
		if err != nil {
			return nil, err
		}
		scoped, _, err := a.service.AdmitScope(ctx, token, namespace)
		if err != nil {
			return nil, inboxError(err)
		}
		return next(scoped, req)
	default:
		return nil, status.Error(codes.Unimplemented, "unsupported selected Inbox operation")
	}
}

func (a inboxAdmission) resolveScope(ctx context.Context, bearer, namespace string) (identity.Actor, bool, error) {
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	decision, err := a.source.AdmitInbox(call, bearer, namespace)
	if err != nil || call.Err() != nil {
		return identity.Actor{}, false, inboxDecisionError(ctx, err)
	}
	if decision.AuthorityID != a.authority || (decision.Role != access.Member && decision.Role != access.Operator) {
		return identity.Actor{}, false, inbox.ErrAuthorityUnavailable
	}
	return decision.Actor, decision.Role == access.Operator, nil
}

func (a inboxAdmission) resolveRegistration(ctx context.Context, bearer, namespace, workloadID string) (identity.Actor, error) {
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	owner, err := a.source.AdmitInboxRegistration(call, bearer, namespace, workloadID)
	if err != nil || call.Err() != nil {
		return identity.Actor{}, inboxDecisionError(ctx, err)
	}
	return owner, nil
}

func inboxHealthStream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
	if info.FullMethod == healthpb.Health_Watch_FullMethodName {
		return next(srv, stream)
	}
	return status.Error(codes.Unimplemented, "unsupported selected Inbox stream")
}

func (r *InboxServer) ListSubscriptionWorkloads(ctx context.Context, request *inboxv1.ListSubscriptionWorkloadsRequest) (*inboxv1.ListSubscriptionWorkloadsResponse, error) {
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
	bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return zero, err
	}
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	result, err := decide(call, bearer)
	if err == nil && call.Err() == nil {
		return result, nil
	}
	return zero, inboxError(inboxDecisionError(ctx, err))
}

func inboxDecisionError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	switch {
	case errors.Is(err, access.ErrUnauthenticated) || status.Code(err) == codes.Unauthenticated:
		return auth.ErrUnauthenticated
	case errors.Is(err, access.ErrPermissionDenied) || status.Code(err) == codes.PermissionDenied:
		return inbox.ErrPermissionDenied
	case errors.Is(err, access.ErrInvalidArgument) || status.Code(err) == codes.InvalidArgument:
		return inbox.ErrInvalidArgument
	default:
		return inbox.ErrAuthorityUnavailable
	}
}
