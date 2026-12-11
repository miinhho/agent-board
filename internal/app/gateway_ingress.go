package app

import (
	"crypto/tls"
	"net/http"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
)

type installedGatewayRuntime struct {
	public              *grpc.Server
	http                *manifestHTTP
	upstream, discovery *http.Transport
	push                *a2ahttp.PushTransport
}

func newInstalledGateway(prepared *bootstrapGatewayReady, rpcTLS *tls.Config, svc *gateway.Service, admission *gatewayAdmission, commands *commandRouter, tel *telemetry) (*installedGatewayRuntime, error) {
	upstream := directhttp.NewTransport()
	upstream.TLSClientConfig = &tls.Config{RootCAs: prepared.Roots, MinVersion: tls.VersionTLS12}
	discovery := newCardDiscoveryTransport().Transport
	discovery.TLSClientConfig.RootCAs = prepared.Roots
	protocols, err := gatewayProtocolsWithTransport(tel, httpsGatewayUpstream{upstream})
	if err != nil {
		return nil, err
	}
	runtime := &installedGatewayRuntime{upstream: upstream, discovery: discovery}
	if prepared.HTTP.Address != "" {
		settings := resolvedSettings{Settings: config.Settings{Gateway: &prepared.Routes}, gatewayAdmission: admission}
		var relay *a2ahttp.PushRelay
		if prepared.Push != nil {
			runtime.push = prepared.Push.Enrollment.Transport(prepared.Roots)
			relay, err = installedPushRelay(svc, admission, prepared.Push.Policy, runtime.push)
			if err != nil {
				runtime.closeTransports()
				return nil, err
			}
		}
		handler, err := gatewayHTTPHandler(settings, svc, commands, protocols, relay)
		if err != nil {
			runtime.closeTransports()
			return nil, err
		}
		runtime.http = newManifestHTTP(prepared.HTTP.TLS, handler)
	}
	unary, stream := grpctransport.LiveNamespace(admission.admit)
	srv := roleGRPC(rpcTLS, append(tel.serverOptions(), grpc.WaitForHandlers(true), grpc.UnaryInterceptor(unary), grpc.StreamInterceptor(stream))...)
	cards := gateway.NewCardRegistrar(svc, prepared.Routes.A2ACardTargets, discovery)
	gatewayv1.RegisterGatewayServiceServer(srv, grpctransport.NewGatewayServer(svc, commands, protocols.mcp, cards))
	registerAccessCaller(srv, identity.Namespaces{}, admission)
	runtime.public = srv
	return runtime, nil
}

func (r *installedGatewayRuntime) closeTransports() {
	r.upstream.CloseIdleConnections()
	r.discovery.CloseIdleConnections()
	if r.push != nil {
		r.push.CloseIdleConnections()
	}
}

type httpsGatewayUpstream struct{ transport *http.Transport }

func (t httpsGatewayUpstream) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, gateway.ErrUpstream
	}
	return t.transport.RoundTrip(req)
}

func installedPushRelay(svc *gateway.Service, admission *gatewayAdmission, policy a2ahttp.PushPolicy, transport *a2ahttp.PushTransport) (*a2ahttp.PushRelay, error) {
	if admission.pushCredential == nil {
		return nil, gateway.ErrAuthorityUnavailable
	}
	return a2ahttp.NewInstalledPushRelay(svc, policy, transport, admission.checkPushCredential)
}
