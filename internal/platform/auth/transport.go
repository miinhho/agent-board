package auth

import (
	"context"
	"net/http"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type principalKey struct{}

// Principal returns the authenticated identity, independently of resource namespace.
func Principal(ctx context.Context) (identity.Principal, bool) {
	principal, ok := ctx.Value(principalKey{}).(identity.Principal)
	return principal, ok
}

func (c *Credentials) HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers := r.Header.Values("Authorization")
		if len(headers) == 1 {
			if actor, err := c.Authenticate(headers[0]); err == nil {
				next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, actor)))
				return
			}
		}
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "invalid or missing bearer credential", http.StatusUnauthorized)
	})
}

func (c *Credentials) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}
		ctx, err := c.verifiedContext(ctx)
		if err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func (c *Credentials) verifiedContext(ctx context.Context) (context.Context, error) {
	headers := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(headers) == 1 {
		if actor, err := c.Authenticate(headers[0]); err == nil {
			return context.WithValue(ctx, principalKey{}, actor), nil
		}
	}
	return nil, status.Error(codes.Unauthenticated, ErrUnauthenticated.Error())
}

func (c *Credentials) Stream() grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info.FullMethod == healthpb.Health_Watch_FullMethodName {
			return handler(srv, stream)
		}
		ctx, err := c.verifiedContext(stream.Context())
		if err != nil {
			return err
		}
		return handler(srv, verifiedStream{stream, ctx})
	}
}

type verifiedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s verifiedStream) Context() context.Context { return s.ctx }
