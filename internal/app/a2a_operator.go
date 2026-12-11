package app

import (
	"context"
	"net/http"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
)

func mountA2AOperator(settings resolvedSettings, service *gateway.Service, routes map[string]http.Handler) *a2ahttp.Verification {
	policy := settings.Gateway.A2AOperator
	if policy == nil {
		return nil
	}
	mounts := make(map[string]a2ahttp.OperatorMount, len(settings.Gateway.A2A))
	for path, mount := range settings.Gateway.A2A {
		fixture := policy.Fixtures[path]
		mounts[path] = a2ahttp.OperatorMount{
			Namespace: mount.Namespace, CapabilityID: mount.CapabilityID,
			Fixture: gateway.A2ATarget{UpstreamID: fixture.UpstreamID, Endpoint: fixture.Endpoint},
		}
	}
	verification := a2ahttp.NewVerification(mounts)
	index := verification.IndexHandler(policy.IndexPath, service, func(w http.ResponseWriter, r *http.Request, namespace string) (context.Context, identity.Actor, bool) {
		ctx, ok := settings.admitGatewayHTTP(w, r, namespace)
		if !ok {
			return nil, identity.Actor{}, false
		}
		actor, _ := rpcauth.Actor(ctx)
		return ctx, actor, true
	})
	routes[policy.IndexPath] = settings.gatewayHTTPAuth(index)
	return verification
}
