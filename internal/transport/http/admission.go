// Package httptransport adapts verified identity and Access decisions to HTTP.
package httptransport

import (
	"context"
	"errors"
	"net/http"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
)

func admitConfigured(w http.ResponseWriter, r *http.Request, namespace string, policy identity.Namespaces) (context.Context, bool) {
	ctx := r.Context()
	principal, _ := auth.Principal(ctx)
	actor, err := policy.Admit(namespace, principal)
	if err == nil {
		return rpcauth.WithActor(ctx, actor), true
	}
	w.Header().Set("Cache-Control", "no-store")
	http.Error(w, identity.ErrNamespaceDenied.Error(), http.StatusForbidden)
	return nil, false
}

func admitLive(w http.ResponseWriter, r *http.Request, namespace string, admit func(context.Context, string, string) (context.Context, error)) (context.Context, bool) {
	bearer, err := auth.ParseBearerHeaders(r.Header.Values("Authorization"))
	return admitToken(w, r, namespace, bearer, err, admit)
}

func admitToken(w http.ResponseWriter, r *http.Request, namespace, bearer string, err error, admit func(context.Context, string, string) (context.Context, error)) (context.Context, bool) {
	if err == nil {
		var scoped context.Context
		scoped, err = admit(r.Context(), bearer, namespace)
		if err == nil {
			return scoped, true
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	code, message := http.StatusServiceUnavailable, "Access admission unavailable"
	switch {
	case errors.Is(err, auth.ErrUnauthenticated), errors.Is(err, access.ErrUnauthenticated):
		w.Header().Set("WWW-Authenticate", "Bearer")
		code, message = http.StatusUnauthorized, auth.ErrUnauthenticated.Error()
	case errors.Is(err, access.ErrPermissionDenied):
		code, message = http.StatusForbidden, identity.ErrNamespaceDenied.Error()
	case errors.Is(err, access.ErrInvalidArgument):
		code, message = http.StatusBadRequest, identity.ErrInvalidNamespace.Error()
	}
	http.Error(w, message, code)
	return nil, false
}
