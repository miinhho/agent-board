package app

import (
	"crypto/tls"
	"net/http"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	httptransport "github.com/miinhho/agent-board/internal/transport/http"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

type installedGatewayRuntime struct {
	public              *grpc.Server
	http                *manifestHTTP
	upstream, discovery *http.Transport
	push                *a2ahttp.PushTransport
}

func newInstalledGateway(prepared *config.GatewayReady, routes *config.GatewayRoutes, rpcTLS *tls.Config, svc *gateway.Service, admission *gatewayAdmission, commands *gateway.CommandRouter, tel *telemetry) (*installedGatewayRuntime, error) {
	upstream := directhttp.NewTransport()
	upstream.TLSClientConfig = &tls.Config{RootCAs: prepared.Roots, MinVersion: tls.VersionTLS12}
	discovery := newCardDiscoveryTransport().Transport
	discovery.TLSClientConfig.RootCAs = prepared.Roots
	protocols, err := gatewayProtocolsWithTransport(tel, httptransport.HTTPSGatewayUpstream{RoundTripper: upstream})
	if err != nil {
		return nil, err
	}
	runtime := &installedGatewayRuntime{upstream: upstream, discovery: discovery}
	if prepared.HTTP.Address != "" {
		var relay *a2ahttp.PushRelay
		if prepared.Push != nil {
			runtime.push = prepared.Push.Enrollment.Transport(prepared.Roots)
			relay, err = a2ahttp.NewInstalledPushRelay(svc, prepared.Push.Policy, runtime.push, a2ahttp.PushAccess{
				AuthorityID: admission.authority, CheckCredential: admission.pushCredential,
			})
			if err != nil {
				runtime.closeTransports()
				return nil, err
			}
		}
		handler, err := newGatewayIngress(routes, httptransport.GatewayAccess{Live: admission.admit}, svc, commands, protocols, relay)
		if err != nil {
			runtime.closeTransports()
			return nil, err
		}
		runtime.http = newManifestHTTP(prepared.HTTP.TLS, handler)
	}
	runtime.public = newLiveGatewayRPC(rpcTLS, svc, admission, commands, protocols, routes.A2ACardTargets, discovery, tel)
	return runtime, nil
}

func newLiveGatewayRPC(rpcTLS *tls.Config, svc *gateway.Service, admission *gatewayAdmission, commands grpctransport.GatewayCommands, protocols httptransport.GatewayProtocols, targets gateway.CardTargets, discovery *http.Transport, tel *telemetry) *grpc.Server {
	unary, stream := grpctransport.LiveNamespace(admission.admit)
	srv := roleGRPC(rpcTLS, append(tel.serverOptions(), grpc.WaitForHandlers(true), grpc.UnaryInterceptor(unary), grpc.StreamInterceptor(stream))...)
	cards := gateway.NewCardRegistrar(svc, targets, discovery)
	gatewayv1.RegisterGatewayServiceServer(srv, grpctransport.NewGatewayServer(svc, commands, protocols.MCP, cards))
	grpctransport.RegisterLiveAccessCaller(srv, admission.authority, admission.caller)
	return srv
}

func (r *installedGatewayRuntime) closeTransports() {
	r.upstream.CloseIdleConnections()
	r.discovery.CloseIdleConnections()
	if r.push != nil {
		r.push.CloseIdleConnections()
	}
}

func newGatewayProtocols(t *telemetry, direct gatewayDirectTransport) (httptransport.GatewayProtocols, error) {
	return gatewayProtocolsWithTransport(t, direct.Transport)
}

func gatewayProtocolsWithTransport(t *telemetry, upstream http.RoundTripper) (httptransport.GatewayProtocols, error) {
	var tracing trace.TracerProvider
	var metrics metric.MeterProvider
	if t != nil {
		if t.traceProvider != nil {
			tracing = t.traceProvider
		}
		if t.meterProvider != nil {
			metrics = t.meterProvider
		}
	}
	return httptransport.NewGatewayProtocols(upstream, tracing, metrics)
}

func gatewayHTTPAccess(settings config.Settings) httptransport.GatewayAccess {
	return httptransport.GatewayAccess{Credentials: settings.Credentials, Namespaces: settings.Identity}
}

func newGatewayIngress(routes *config.GatewayRoutes, admission httptransport.GatewayAccess, svc *gateway.Service, commands gateway.CommandProvider, protocols httptransport.GatewayProtocols, relay *a2ahttp.PushRelay) (http.Handler, error) {
	return protocols.NewHandler(svc, commands, httptransport.GatewayMounts{
		MCP: routes.MCP, A2A: routes.A2A, A2AOperator: routes.A2AOperator, ConfiguredPush: routes.A2APush,
	}, admission, relay)
}
