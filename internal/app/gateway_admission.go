package app

import (
	"context"
	"errors"
	"net/http"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
)

// The composition owner supplies either its joined Access store or a dedicated
// split Access client. Domain endpoints own neither resource.
type gatewayAdmission struct {
	authority      string
	source         grpctransport.ScopeSource
	caller         func(context.Context, string) (access.CallerSnapshot, error)
	pushCredential func(context.Context, string, identity.Actor, string) error
}

func (a *gatewayAdmission) decide(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	return grpctransport.ReadScope(ctx, a.source, a.authority, bearer, namespace)
}

func (a *gatewayAdmission) checkPushCredential(ctx context.Context, owner identity.Actor, ref gateway.PushCredentialRef) error {
	if ref.AuthorityID != a.authority {
		return gateway.ErrForbidden
	}
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	err := a.pushCredential(call, ref.AuthorityID, owner, ref.CredentialID)
	if err == nil && call.Err() == nil {
		return nil
	}
	if errors.Is(err, access.ErrPermissionDenied) {
		return gateway.ErrForbidden
	}
	return gateway.ErrAuthorityUnavailable
}

func (a *gatewayAdmission) admit(ctx context.Context, bearer, namespace string) (context.Context, error) {
	admission, err := a.decide(ctx, bearer, namespace)
	if err != nil {
		return nil, err
	}
	actor := identity.Actor{Principal: admission.Principal, Namespace: admission.Namespace}
	ctx = grpctransport.WithDecision(ctx, admission)
	ctx = a2ahttp.WithPushCredential(ctx, gateway.PushCredentialRef{AuthorityID: admission.AuthorityID, CredentialID: admission.CredentialID})
	ctx = gateway.WithDispatchAdmission(ctx, func(call context.Context, requireOperator bool) error {
		current, err := a.decide(call, bearer, namespace)
		if call.Err() != nil {
			return call.Err()
		}
		switch {
		case err == nil:
			if current.Principal == actor.Principal && current.CredentialID == admission.CredentialID &&
				(!requireOperator || current.Role == access.Operator) {
				return nil
			}
			return gateway.ErrForbidden
		case errors.Is(err, access.ErrUnauthenticated), errors.Is(err, access.ErrPermissionDenied):
			return gateway.ErrForbidden
		default:
			return gateway.ErrAuthorityUnavailable
		}
	})
	return ctx, nil
}

func (s resolvedSettings) gatewayHTTPAuth(next http.Handler) http.Handler {
	if s.gatewayAdmission != nil {
		return next
	}
	return s.credentials.HTTP(next)
}

func (s resolvedSettings) admitGatewayHTTP(w http.ResponseWriter, r *http.Request, namespace string) (context.Context, bool) {
	ctx := r.Context()
	if s.gatewayAdmission == nil {
		principal, _ := auth.Principal(ctx)
		actor, err := s.identity.Admit(namespace, principal)
		if err == nil {
			return rpcauth.WithActor(ctx, actor), true
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, identity.ErrNamespaceDenied.Error(), http.StatusForbidden)
		return nil, false
	}

	a := s.gatewayAdmission
	bearer, err := auth.ParseBearerHeaders(r.Header.Values("Authorization"))
	if err == nil {
		var scoped context.Context
		scoped, err = a.admit(ctx, bearer, namespace)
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
