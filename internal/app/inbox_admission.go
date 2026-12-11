package app

import (
	"context"
	"errors"
	"strings"
	"time"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type inboxAuthority interface {
	ListInboxWorkloads(context.Context, string, string, access.PageRequest[string]) (access.Page[string, string], error)
	AdmitInboxRegistration(context.Context, string, string, string) (identity.Actor, error)
}

// Only the two receiver methods that perform their own live authorization may
// bypass the legacy interceptors, and only when that receiver has an authority.
func inboxAdmissionUnary(legacy grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		switch info.FullMethod {
		case inboxv1.InboxService_ListSubscriptionWorkloads_FullMethodName, inboxv1.InboxService_RegisterSubscription_FullMethodName:
			if receiver, ok := info.Server.(*inboxRPC); ok && receiver.admission != nil {
				return next(ctx, req)
			}
		}
		return legacy(ctx, req, info, next)
	}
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
	headers := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(headers) != 1 {
		return zero, status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	}
	scheme, bearer, ok := strings.Cut(headers[0], " ")
	if !ok || !strings.EqualFold(scheme, "bearer") || auth.ValidateBearerToken(bearer) != nil {
		return zero, status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	}
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	result, err := decide(call, bearer)
	if err == nil && call.Err() == nil {
		return result, nil
	}
	if ctx.Err() != nil {
		return zero, status.FromContextError(ctx.Err()).Err()
	}
	switch {
	case errors.Is(err, access.ErrUnauthenticated) || status.Code(err) == codes.Unauthenticated:
		return zero, status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	case errors.Is(err, access.ErrPermissionDenied) || status.Code(err) == codes.PermissionDenied:
		return zero, status.Error(codes.PermissionDenied, "Inbox access denied")
	case errors.Is(err, access.ErrInvalidArgument) || status.Code(err) == codes.InvalidArgument:
		return zero, status.Error(codes.InvalidArgument, "invalid Inbox request")
	default:
		return zero, status.Error(codes.Unavailable, "Inbox Access authority unavailable")
	}
}
