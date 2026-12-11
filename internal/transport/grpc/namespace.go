package grpctransport

import (
	"context"
	"strings"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/rpcwire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func ConfiguredNamespace(policy identity.Namespaces) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	return namespaceInterceptors(func(ctx context.Context, namespace string) (context.Context, error) {
		principal, ok := auth.Principal(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing verified caller")
		}
		actor, err := policy.Admit(namespace, principal)
		if err != nil {
			return nil, rpcwire.PublicError(err,
				rpcwire.ErrorCode{Err: identity.ErrInvalidNamespace, Code: codes.InvalidArgument},
				rpcwire.ErrorCode{Err: identity.ErrNamespaceDenied, Code: codes.PermissionDenied})
		}
		return rpcauth.WithActor(ctx, actor), nil
	})
}

func LiveNamespace(admit func(ctx context.Context, bearer, namespace string) (context.Context, error)) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	return namespaceInterceptors(func(ctx context.Context, namespace string) (context.Context, error) {
		bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
		if err != nil {
			return nil, err
		}
		scoped, err := admit(ctx, bearer, namespace)
		if err != nil {
			return nil, AccessAdmissionError(ctx, err)
		}
		return scoped, nil
	})
}

func namespaceInterceptors(admit func(context.Context, string) (context.Context, error)) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	scope := func(ctx context.Context, req any) (context.Context, error) {
		request, ok := req.(interface{ GetNamespace() string })
		if !ok {
			return nil, status.Error(codes.Internal, "resource RPC has no namespace field")
		}
		return admit(ctx, request.GetNamespace())
	}
	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if info.FullMethod == accessv1.AccessService_GetCaller_FullMethodName || strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return next(ctx, req)
		}
		ctx, err := scope(ctx, req)
		if err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
	streaming := func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return next(srv, stream)
		}
		if info.IsClientStream {
			return status.Error(codes.Unimplemented, "client-streaming resource RPCs are unsupported")
		}
		return next(srv, &namespaceServerStream{ServerStream: stream, admit: scope})
	}
	return unary, streaming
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
