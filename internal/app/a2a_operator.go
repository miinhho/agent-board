package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
)

type a2aOperatorSettings struct {
	IndexPath string                        `json:"index_path"`
	Fixtures  map[string]a2aFixtureSettings `json:"fixtures,omitempty"`
}

type a2aFixtureSettings struct {
	UpstreamID string `json:"upstream_id"`
	Endpoint   string `json:"endpoint"`
}

func (cfg gatewaySettings) validateA2AOperator(occupied map[string]struct{}) error {
	policy := cfg.A2AOperator
	if policy == nil {
		return nil
	}
	if _, collision := occupied[policy.IndexPath]; collision || !a2ahttp.ExactVerificationPath(policy.IndexPath) {
		return errors.New("invalid or duplicate gateway.a2a_operator.index_path")
	}
	for path, fixture := range policy.Fixtures {
		_, mounted := cfg.A2A[path]
		endpoint, err := gateway.ParseA2AEndpoint(fixture.Endpoint)
		if !mounted || !a2ahttp.ExactVerificationPath(path) || gateway.ValidateID(fixture.UpstreamID) != nil ||
			err != nil || endpoint.Scheme != "https" {
			return fmt.Errorf("invalid gateway.a2a_operator fixture for path %q", path)
		}
	}
	return nil
}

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
