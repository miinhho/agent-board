package app

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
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
		endpoint, err := url.Parse(fixture.Endpoint)
		if !mounted || !a2ahttp.ExactVerificationPath(path) || gateway.ValidateID(fixture.UpstreamID) != nil ||
			err != nil || endpoint.Scheme != "https" || gateway.ValidateA2AHTTPS(fixture.Endpoint) != nil {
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
	routes[policy.IndexPath] = settings.gatewayHTTPAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.EscapedPath() != policy.IndexPath {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		namespaces := query["namespace"]
		if err != nil || len(namespaces) != 1 {
			http.Error(w, "expected one namespace", http.StatusBadRequest)
			return
		}
		ctx, ok := settings.admitGatewayHTTP(w, r, namespaces[0], false)
		if !ok {
			return
		}
		actor, _ := actorFrom(ctx)
		if query.Has("mode") || query.Has("path") || query.Has("capability") ||
			query.Has("pageSize") || query.Has("pageToken") {
			a2aConfiguredGrantContext(ctx, w, service, verification, actor, query)
			return
		}
		rows, err := verification.Index(ctx, service, actor)
		if errors.Is(err, gateway.ErrForbidden) {
			http.Error(w, "operator access denied", http.StatusForbidden)
			return
		}
		if err != nil {
			http.Error(w, "route inspection unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Routes []a2ahttp.OperatorRoute `json:"routes"`
		}{rows})
	}))
	return verification
}
