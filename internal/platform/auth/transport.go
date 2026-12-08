package auth

import (
	"context"
	"net/http"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type principalKey struct{}

// Principal returns the actor verified by the ingress middleware, never by an RPC payload.
func Principal(ctx context.Context) (identity.Principal, bool) {
	actor, ok := ctx.Value(principalKey{}).(identity.Principal)
	return actor, ok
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
		headers := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(headers) == 1 {
			if actor, err := c.Authenticate(headers[0]); err == nil {
				return handler(context.WithValue(ctx, principalKey{}, actor), req)
			}
		}
		return nil, status.Error(codes.Unauthenticated, ErrUnauthenticated.Error())
	}
}
