package app

import (
	"context"
	"errors"
	"net/http"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The composition owner supplies either its joined Access store or a dedicated
// split Access client. Domain endpoints own neither resource.
type gatewayAdmission struct {
	authority      string
	source         grpctransport.ScopeSource
	caller         func(context.Context, string) (*accessv1.GetCallerResponse, error)
	pushCredential func(context.Context, string, identity.Actor, string) error
}

func (a *gatewayAdmission) decide(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	return grpctransport.DecideScope(ctx, a.source, a.authority, bearer, namespace)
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
	if errors.Is(err, access.ErrPermissionDenied) || status.Code(err) == codes.PermissionDenied {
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
		switch status.Code(err) {
		case codes.OK:
			if current.Principal == actor.Principal && current.CredentialID == admission.CredentialID &&
				(!requireOperator || current.Role == access.Operator) {
				return nil
			}
			return gateway.ErrForbidden
		case codes.Unauthenticated, codes.PermissionDenied:
			return gateway.ErrForbidden
		default:
			return gateway.ErrAuthorityUnavailable
		}
	})
	return ctx, nil
}

func (a *gatewayAdmission) admitCaller(ctx context.Context) (*accessv1.GetCallerResponse, error) {
	bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	reply, err := a.caller(call, bearer)
	if err != nil {
		return nil, grpctransport.AccessAdmissionError(ctx, err)
	}
	principal := identity.Principal{Kind: identity.Kind(reply.GetPrincipalKind()), SubjectID: reply.GetSubjectId()}
	if reply.GetAuthorityId() != a.authority || !principal.Valid() {
		return nil, status.Error(codes.Unavailable, "Access discovery unavailable")
	}
	if err := call.Err(); err != nil {
		return nil, grpctransport.AccessAdmissionError(ctx, err)
	}
	return reply, nil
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
	bearer, err := rpcauth.Bearer(r.Header.Values("Authorization"))
	if err == nil {
		var scoped context.Context
		scoped, err = a.admit(ctx, bearer, namespace)
		if err == nil {
			return scoped, true
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	code := http.StatusServiceUnavailable
	switch status.Code(err) {
	case codes.Unauthenticated:
		w.Header().Set("WWW-Authenticate", "Bearer")
		code = http.StatusUnauthorized
	case codes.PermissionDenied:
		code = http.StatusForbidden
	case codes.InvalidArgument:
		code = http.StatusBadRequest
	}
	http.Error(w, status.Convert(err).Message(), code)
	return nil, false
}
