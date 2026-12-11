package app

import (
	"context"
	"errors"
	"strings"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type actorKey struct{}

func actorFrom(ctx context.Context) (identity.Actor, error) {
	if actor, ok := ctx.Value(actorKey{}).(identity.Actor); ok {
		return actor, nil
	}
	return identity.Actor{}, status.Error(codes.Unauthenticated, "missing verified caller")
}

func admitRequest(ctx context.Context, policy identity.Namespaces, req any) (context.Context, error) {
	principal, ok := auth.Principal(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing verified caller")
	}
	request, ok := req.(interface{ GetNamespace() string })
	if !ok {
		return nil, status.Error(codes.Internal, "resource RPC has no namespace field")
	}
	actor, err := policy.Admit(request.GetNamespace(), principal)
	if err != nil {
		return nil, publicError(err,
			errorCode{identity.ErrInvalidNamespace, codes.InvalidArgument},
			errorCode{identity.ErrNamespaceDenied, codes.PermissionDenied})
	}
	return context.WithValue(ctx, actorKey{}, actor), nil
}

func namespaceUnary(policy identity.Namespaces) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == accessv1.AccessService_GetCaller_FullMethodName || strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}
		ctx, err := admitRequest(ctx, policy, req)
		if err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func namespaceStream(policy identity.Namespaces) grpc.StreamServerInterceptor {
	return scopedStream(func(ctx context.Context, req any) (context.Context, error) {
		return admitRequest(ctx, policy, req)
	})
}

func scopedStream(admit func(context.Context, any) (context.Context, error)) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(srv, stream)
		}
		if info.IsClientStream {
			return status.Error(codes.Unimplemented, "client-streaming resource RPCs are unsupported")
		}
		return handler(srv, &namespaceServerStream{ServerStream: stream, admit: admit})
	}
}

type namespaceServerStream struct {
	grpc.ServerStream
	admit func(context.Context, any) (context.Context, error)
	ctx   context.Context
}

func (s *namespaceServerStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return s.ServerStream.Context()
}

func (s *namespaceServerStream) RecvMsg(req any) error {
	if err := s.ServerStream.RecvMsg(req); err != nil {
		return err
	}
	var err error
	s.ctx, err = s.admit(s.ServerStream.Context(), req)
	return err
}

func admitDelegated(policy identity.Namespaces, actor identity.Actor) error {
	if _, err := policy.Admit(actor.Namespace, actor.Principal); err != nil {
		return status.Error(codes.PermissionDenied, identity.ErrNamespaceDenied.Error())
	}
	return nil
}

func admittedWorker(policy identity.Namespaces, owner identity.Actor, worker workload) (identity.Actor, error) {
	if owner.Kind != identity.User {
		return identity.Actor{}, identity.ErrNamespaceDenied
	}
	if _, err := policy.Admit(owner.Namespace, owner.Principal); err != nil {
		return identity.Actor{}, err
	}
	if worker.SubjectID == "" {
		return identity.Actor{}, errors.New("no workload configured for operation")
	}
	return policy.Admit(owner.Namespace, identity.Principal{Kind: identity.Workload, SubjectID: worker.SubjectID})
}
