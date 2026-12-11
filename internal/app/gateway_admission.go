package app

import (
	"context"
	"errors"
	"net/http"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	httptransport "github.com/miinhho/agent-board/internal/transport/http"
)

// The composition owner supplies either its joined Access store or a dedicated
// split Access client. Domain endpoints own neither resource.
type gatewayAdmission struct {
	authority      string
	source         access.ScopeSource
	caller         func(context.Context, string) (access.CallerSnapshot, error)
	pushCredential func(context.Context, string, identity.Actor, string) error
}

func (a *gatewayAdmission) decide(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	return access.ReadScope(ctx, a.source, a.authority, bearer, namespace)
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
	ctx = grpctransport.WithDecision(ctx, admission)
	ctx = a2ahttp.WithPushCredential(ctx, gateway.PushCredentialRef{AuthorityID: admission.AuthorityID, CredentialID: admission.CredentialID})
	ctx = gateway.WithDispatchAdmission(ctx, gateway.LiveDispatch(admission, func(call context.Context) (access.Admission, error) {
		return a.decide(call, bearer, namespace)
	}))
	return ctx, nil
}

func (s resolvedSettings) gatewayHTTPAuth(next http.Handler) http.Handler {
	if s.gatewayAdmission != nil {
		return next
	}
	return s.Credentials.HTTP(next)
}

func (s resolvedSettings) admitGatewayHTTP(w http.ResponseWriter, r *http.Request, namespace string) (context.Context, bool) {
	if s.gatewayAdmission != nil {
		return httptransport.AdmitLive(w, r, namespace, s.gatewayAdmission.admit)
	}
	return httptransport.AdmitConfigured(w, r, namespace, s.Identity)
}
