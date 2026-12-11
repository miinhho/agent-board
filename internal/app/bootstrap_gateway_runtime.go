package app

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"google.golang.org/grpc"
)

type installedGatewayRuntime struct {
	public              *grpc.Server
	http                *manifestHTTP
	upstream, discovery *http.Transport
	push                pushPeerTransports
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
	svc := gateway.NewDirectService(store, decisionOperator)
	runtime := &installedGatewayRuntime{upstream: upstream, discovery: discovery}
	if config.http.address != "" {
		settings := resolvedSettings{serviceSettings: serviceSettings{Gateway: &config.routes}, gatewayAdmission: admission}
		var relay *a2ahttp.PushRelay
		if config.push != nil {
			runtime.push = newPushPeerTransports(config.roots, config.push.pins)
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
	srv := roleGRPC(rpcTLS, append(tel.serverOptions(), grpc.WaitForHandlers(true), grpc.UnaryInterceptor(admission.unary()), grpc.StreamInterceptor(scopedStream(admission.admitRPC)))...)
	cards := gateway.NewCardRegistrar(svc, config.routes.A2ACardTargets, discovery)
	gatewayv1.RegisterGatewayServiceServer(srv, &gatewayRPC{svc: svc, mcp: protocols.mcp, cards: cards})
	accessv1.RegisterAccessServiceServer(srv, accessRPC{admission: admission})
	runtime.public = srv
	return runtime, nil
}

func (r *installedGatewayRuntime) closeTransports() {
	r.upstream.CloseIdleConnections()
	r.discovery.CloseIdleConnections()
	r.push.close()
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

type manifestHTTP struct {
	server   *http.Server
	cancel   context.CancelFunc
	gate     sync.Mutex
	closing  bool
	handlers sync.WaitGroup
}

func newManifestHTTP(config *tls.Config, handler http.Handler) *manifestHTTP {
	life, cancel := context.WithCancel(context.Background())
	r := &manifestHTTP{cancel: cancel}
	r.server = gatewayHTTPServer(config, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.gate.Lock()
		if r.closing {
			r.gate.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		r.handlers.Add(1)
		r.gate.Unlock()
		defer r.handlers.Done()
		handler.ServeHTTP(w, req)
	}))
	r.server.BaseContext = func(net.Listener) context.Context { return life }
	return r
}

func (r *manifestHTTP) Serve(listener net.Listener) error {
	err := r.server.ServeTLS(listener, "", "")
	if errors.Is(err, http.ErrServerClosed) {
		return grpc.ErrServerStopped
	}
	return err
}

func (r *manifestHTTP) Stop() {
	r.gate.Lock()
	r.closing = true
	r.gate.Unlock()
	r.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.server.Shutdown(ctx); err != nil {
		_ = r.server.Close()
	}
	// Shutdown/Close can return while a handler unwinds a blocked read/write.
	// The gate forbids new dependents before this join releases their stores.
	r.handlers.Wait()
}
