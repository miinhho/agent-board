package app

import (
	"crypto/tls"
	"net/http"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
)

type installedGatewayRuntime struct {
	public              *grpc.Server
	http                *manifestHTTP
	upstream, discovery *http.Transport
	push                *a2ahttp.PushTransport
}

func newInstalledGateway(config *bootstrapGatewayReady, rpcTLS *tls.Config, store gateway.DirectStore, admission *gatewayAdmission, tel *telemetry) (*installedGatewayRuntime, error) {
	upstream := directhttp.NewTransport()
	upstream.TLSClientConfig = &tls.Config{RootCAs: config.roots, MinVersion: tls.VersionTLS12}
	discovery := newCardDiscoveryTransport().Transport
	discovery.TLSClientConfig.RootCAs = config.roots
	protocols, err := gatewayProtocolsWithTransport(tel, httpsGatewayUpstream{upstream})
	if err != nil {
		return nil, err
	}
	svc := gateway.NewDirectService(store, rpcauth.IsOperator)
	runtime := &installedGatewayRuntime{upstream: upstream, discovery: discovery}
	if config.http.address != "" {
		settings := resolvedSettings{serviceSettings: serviceSettings{Gateway: &config.routes}, gatewayAdmission: admission}
		var relay *a2ahttp.PushRelay
		if config.push != nil {
			runtime.push = config.push.enrollment.Transport(config.roots)
			relay, err = config.push.relay(svc, admission, runtime.push)
			if err != nil {
				runtime.closeTransports()
				return nil, err
			}
		}
		handler, err := gatewayHTTPHandler(settings, svc, nil, protocols, relay)
		if err != nil {
			runtime.closeTransports()
			return nil, err
		}
		runtime.http = newManifestHTTP(config.http.tls, handler)
	}
	unary, stream := grpctransport.LiveNamespace(admission.admit)
	srv := roleGRPC(rpcTLS, append(tel.serverOptions(), grpc.WaitForHandlers(true), grpc.UnaryInterceptor(unary), grpc.StreamInterceptor(stream))...)
	cards := gateway.NewCardRegistrar(svc, config.routes.A2ACardTargets, discovery)
	gatewayv1.RegisterGatewayServiceServer(srv, grpctransport.NewGatewayServer(svc, nil, protocols.mcp, cards))
	accessv1.RegisterAccessServiceServer(srv, accessRPC{admission: admission})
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
