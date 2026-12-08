// Package ingress bridges authenticated HTTP requests to protocol handlers.
package ingress

import (
	"context"
	"errors"
	"net/http"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type principalKey struct{}

const maxRequestBytes = 4 << 20

// Authenticate gates every protocol request, including negotiation and any
// SDK operation that does not call back into the Gateway service.
func Authenticate(resolve gateway.PrincipalResolver, authorize func(context.Context, identity.Principal) error, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		p, ok := resolve(r.Context())
		if !ok || gateway.ValidatePrincipal(p) != nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		if err := authorize(r.Context(), p); err != nil {
			switch {
			case errors.Is(err, gateway.ErrNotFound), errors.Is(err, gateway.ErrForbidden):
				http.NotFound(w, r)
			default:
				http.Error(w, "gateway unavailable", http.StatusInternalServerError)
			}
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
	})
}

func Principal(ctx context.Context) identity.Principal {
	p, _ := ctx.Value(principalKey{}).(identity.Principal)
	return p
}
