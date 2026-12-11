package httptransport

import (
	"context"
	"net/http"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// GatewayProtocols shares the observed MCP adapter with the RPC receiver.
type GatewayProtocols struct {
	MCP mcphttp.Adapter
	a2a http.RoundTripper
	tel *gatewayTelemetry
}

func NewGatewayProtocols(upstream http.RoundTripper, tracing trace.TracerProvider, metrics metric.MeterProvider) (GatewayProtocols, error) {
	observations, err := newGatewayTelemetry(tracing, metrics)
	if err != nil {
		return GatewayProtocols{}, err
	}
	return GatewayProtocols{
		MCP: mcphttp.NewAdapter(observations.upstreamTransport("mcp", upstream)),
		a2a: observations.upstreamTransport("a2a", upstream),
		tel: observations,
	}, nil
}

// HTTPSGatewayUpstream rejects non-TLS destinations for manifest deployments.
type HTTPSGatewayUpstream struct{ http.RoundTripper }

func (t HTTPSGatewayUpstream) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, gateway.ErrUpstream
	}
	return t.RoundTripper.RoundTrip(req)
}

type GatewayMounts struct {
	MCP            map[string]mcphttp.Route
	A2A            map[string]a2ahttp.Route
	A2AOperator    *a2ahttp.OperatorSettings
	InventoryPath  string
	ConfiguredPush *a2ahttp.PushPolicy
}

// GatewayAccess uses either live Access scope decisions or configured credentials
// and membership. The configured push relay also uses Namespaces to recheck its owner.
type GatewayAccess struct {
	Credentials *auth.Credentials
	Namespaces  identity.Namespaces
	Live        func(context.Context, string, string) (context.Context, error)
	Inventory   func(context.Context, string, string) (context.Context, error)
}

func (a GatewayAccess) authenticate(next http.Handler) http.Handler {
	if a.Live != nil {
		return next
	}
	return a.Credentials.HTTP(next)
}

func (a GatewayAccess) admit(w http.ResponseWriter, r *http.Request, namespace string) (context.Context, bool) {
	if a.Live != nil {
		return admitLive(w, r, namespace, a.Live)
	}
	return admitConfigured(w, r, namespace, a.Namespaces)
}

func (a GatewayAccess) scope(namespace string, next http.Handler) http.Handler {
	return a.authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ctx, ok := a.admit(w, r, namespace); ok {
			next.ServeHTTP(w, r.WithContext(ctx))
		}
	}))
}

func (a GatewayAccess) operatorScope(w http.ResponseWriter, r *http.Request, namespace string) (context.Context, identity.Actor, bool) {
	ctx, ok := a.admit(w, r, namespace)
	if !ok {
		return nil, identity.Actor{}, false
	}
	actor, _ := rpcauth.Actor(ctx)
	return ctx, actor, true
}

func scopedActor(ctx context.Context) (identity.Actor, bool) {
	actor, err := rpcauth.Actor(ctx)
	return actor, err == nil
}

func (p GatewayProtocols) NewHandler(svc *gateway.Service, commands gateway.CommandProvider, mounts GatewayMounts, admission GatewayAccess, relay *a2ahttp.PushRelay) (http.Handler, error) {
	routes := make(map[string]http.Handler, len(mounts.MCP)+len(mounts.A2A))
	for path, route := range mounts.MCP {
		handler, err := p.MCP.NewHandler(svc, route.VirtualServerID, scopedActor, commands)
		if err != nil {
			return nil, err
		}
		routes[path] = p.tel.handler("mcp", admission.scope(route.Namespace, handler))
	}
	if mounts.ConfiguredPush != nil {
		var err error
		relay, err = a2ahttp.NewPushRelay(svc, *mounts.ConfiguredPush, p.a2a, func(actor identity.Actor) bool {
			_, err := admission.Namespaces.Admit(actor.Namespace, actor.Principal)
			return err == nil
		})
		if err != nil {
			return nil, err
		}
	}
	if relay != nil {
		// This endpoint authenticates the upstream callback, not an Access caller.
		routes[relay.Path()] = relay
	}
	var verification *a2ahttp.Verification
	if operator := mounts.A2AOperator; operator != nil {
		verification = operator.Verification(mounts.A2A)
		index := verification.IndexHandler(operator.IndexPath, svc, admission.operatorScope)
		routes[operator.IndexPath] = admission.authenticate(index)
	}
	if path := mounts.InventoryPath; path != "" {
		routes[path] = admission.authenticate(admission.inventory(path, svc))
	}
	for path, route := range mounts.A2A {
		handler, err := verification.RouteHandler(svc, path, route.CapabilityID, scopedActor, p.a2a, relay)
		if err != nil {
			return nil, err
		}
		routes[path] = p.tel.handler("a2a", admission.scope(route.Namespace, handler))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handler := routes[r.URL.Path]; handler != nil {
			handler.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	}), nil
}
