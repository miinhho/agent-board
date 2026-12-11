package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	httptransport "github.com/miinhho/agent-board/internal/transport/http"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestDirectGatewayUpstreamHTTP(t *testing.T) {
	// net/http caches its proxy environment lookup for the process.
	const child = "AGENT_BOARD_TEST_DIRECT_PEER_CHILD"
	if os.Getenv(child) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		binary, err := os.Executable()
		mustWork(t, err)
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestDirectGatewayUpstreamHTTP$", "-test.v")
		cmd.Env = append(cmd.Environ(), child+"=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated HTTPS proxy test: %v\n%s", err, output)
		}
		return
	}

	var proxyHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || !strings.HasPrefix(r.Host, "peer.example.com:") {
			t.Errorf("unexpected proxy request %s %s", r.Method, r.Host)
		}
		proxyHits.Add(1)
		http.Error(w, "decoy proxy", http.StatusForbidden)
	}))
	t.Cleanup(proxy.Close)
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	for _, tc := range []struct {
		name                 string
		traced, verification bool
	}{
		{"plain", false, false},
		{"traced", true, false},
		{"verification", false, true},
		{"verification-traced", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkDirectGatewayHTTP(t, &proxyHits, tc.traced, tc.verification)
		})
	}
}

func checkDirectGatewayHTTP(t *testing.T, proxyHits *atomic.Int32, traced, verification bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	mcpServer := mcp.NewServer(&mcp.Implementation{Name: "direct-peer-fixture"}, nil)
	mcpServer.AddTool(&mcp.Tool{Name: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "direct MCP"}}}, nil
	})
	mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, &mcp.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true, DisableLocalhostProtection: true,
	})
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.TLS.ServerName != "peer.example.com" {
			t.Error("did not negotiate TLS for the configured authority")
		}
		if tracecontext.Parse(r.Header.Get(tracecontext.Header)).IsValid() != traced {
			t.Errorf("unexpected trace propagation to %s", r.URL.Path)
		}
		for _, name := range []string{"Authorization", "Cookie", "Tracestate", "Baggage"} {
			if len(r.Header.Values(name)) != 0 {
				t.Errorf("ingress %s header reached %s", name, r.URL.Path)
			}
		}
		switch r.URL.Path {
		case "/mcp":
			mcpHandler.ServeHTTP(w, r)
		case "/a2a":
			var call struct{ ID json.RawMessage }
			if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err := fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"message":{"contextId":"direct-test","messageId":"reply","role":"ROLE_AGENT","parts":[{"text":"direct A2A"}]}}}`, call.ID); err != nil {
				t.Error(err)
			}
		default:
			t.Errorf("unexpected upstream path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(upstream.Close)
	_, port, err := net.SplitHostPort(upstream.Listener.Addr().String())
	mustWork(t, err)
	authority := net.JoinHostPort("peer.example.com", port)
	origin := "https://" + authority

	ambient := &http.Transport{Proxy: http.ProxyFromEnvironment}
	defer ambient.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin, nil)
	mustWork(t, err)
	before := proxyHits.Load()
	if resp, err := (&http.Client{Transport: ambient}).Do(req); err == nil {
		mustWork(t, resp.Body.Close())
		t.Fatal("ambient HTTP client did not hit the rejecting proxy")
	}
	if proxyHits.Load() != before+1 {
		t.Fatal("HTTP proxy positive control was not observed")
	}

	transport := directhttp.NewTransport()
	t.Cleanup(transport.CloseIdleConnections)
	roots := x509.NewCertPool()
	roots.AddCert(upstream.Certificate())
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	dial := transport.DialContext
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		// Replace only fixture DNS; a transport selecting the proxy can still reach it.
		if addr == authority {
			addr = upstream.Listener.Addr().String()
		}
		return dial(ctx, network, addr)
	}
	var tracing trace.TracerProvider
	recorder := tracetest.NewSpanRecorder()
	if traced {
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		t.Cleanup(func() { mustWork(t, provider.Shutdown(context.Background())) })
		tracing = provider
	}
	protocols, err := httptransport.NewGatewayProtocols(httptransport.HTTPSGatewayUpstream{RoundTripper: transport}, tracing, nil)
	mustWork(t, err)

	actor := identity.Actor{Namespace: "direct-peer", Principal: identity.Principal{SubjectID: "operator", Kind: identity.User}}
	token := strings.Repeat("d", 32)
	store, err := storage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	service := gateway.NewDirectService(store, func(_ context.Context, p identity.Actor) bool { return p == actor })
	for _, pair := range []struct {
		name, tool string
		protocol   gateway.Protocol
	}{{"mcp", "echo", gateway.MCP}, {"a2a", "", gateway.A2A}} {
		mustWork(t, service.PutUpstream(ctx, actor, gateway.Upstream{ID: pair.name, Protocol: pair.protocol, Endpoint: origin + "/" + pair.name}))
		mustWork(t, service.PutCapability(ctx, actor, gateway.Capability{
			ID: pair.name + "-cap", Protocol: pair.protocol, UpstreamID: pair.name, UpstreamTool: pair.tool, Permission: pair.name + ".invoke",
		}))
		mustWork(t, service.SetGrant(ctx, actor, gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: pair.name + ".invoke"}, true))
	}
	mustWork(t, service.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: "mcp-tools", Tools: []gateway.ToolBinding{{Alias: "echo", CapabilityID: "mcp-cap"}}}))
	mounts := httptransport.GatewayMounts{
		MCP: map[string]mcphttp.Route{"/mcp": {Namespace: actor.Namespace, VirtualServerID: "mcp-tools"}},
		A2A: map[string]a2ahttp.Route{"/a2a": {Namespace: actor.Namespace, CapabilityID: "a2a-cap"}},
	}
	if verification {
		mounts.A2AOperator = &a2ahttp.OperatorSettings{IndexPath: "/ops/a2a"}
	}
	handler, err := protocols.NewHandler(service, gateway.NewCommandRouter(0, false), mounts, httptransport.GatewayAccess{
		Live: func(ctx context.Context, bearer, namespace string) (context.Context, error) {
			if bearer != token || namespace != actor.Namespace {
				return nil, auth.ErrUnauthenticated
			}
			return rpcauth.WithScopedActor(ctx, actor, true), nil
		},
	}, nil)
	mustWork(t, err)
	ingress := httptest.NewTLSServer(handler)
	t.Cleanup(ingress.Close)
	caller := ingress.Client()
	callerTransport := caller.Transport
	caller.Transport = gatewayFixtureHeaders{RoundTripper: callerTransport, token: token}
	t.Cleanup(callerTransport.(*http.Transport).CloseIdleConnections)

	session, err := mcp.NewClient(&mcp.Implementation{Name: "fixture-caller"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: ingress.URL + "/mcp", HTTPClient: caller, DisableStandaloneSSE: true,
	}, nil)
	mustWork(t, err)
	defer func() { _ = session.Close() }()
	mcpResult, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{}})
	mustWork(t, err)
	if len(mcpResult.Content) != 1 {
		t.Fatalf("MCP fixture content = %v", mcpResult.Content)
	}
	if text, ok := mcpResult.Content[0].(*mcp.TextContent); !ok || text.Text != "direct MCP" {
		t.Fatalf("MCP fixture response was not relayed: %v", mcpResult.Content)
	}

	const payload = `{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":"direct-request","role":"ROLE_USER","parts":[{"text":"hello"}]}}}`
	req, err = http.NewRequestWithContext(ctx, http.MethodPost, ingress.URL+"/a2a", strings.NewReader(payload))
	mustWork(t, err)
	req.Header.Set("A2A-Version", "1.0")
	req.Header.Set("Content-Type", "application/json")
	response, err := caller.Do(req)
	mustWork(t, err)
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, 8192))
	mustWork(t, err)
	if response.StatusCode != http.StatusOK || !strings.Contains(string(body), "direct A2A") {
		t.Fatalf("A2A fixture response was not relayed: %d %s", response.StatusCode, body)
	}
	for _, name := range []string{"gateway.mcp.upstream", "gateway.a2a.upstream"} {
		found := false
		for _, span := range recorder.Ended() {
			if span.Name() == name && span.Parent().IsValid() {
				found = true
				break
			}
		}
		if found != traced {
			t.Errorf("span %s was present=%t", name, found)
		}
	}
	if proxyHits.Load() != before+1 {
		t.Fatal("a Gateway route consulted the ambient proxy")
	}
}

type gatewayFixtureHeaders struct {
	http.RoundTripper
	token string
}

func (c gatewayFixtureHeaders) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Cookie", "session=ingress-only")
	r.Header.Set(tracecontext.Header, "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
	r.Header.Set("Tracestate", "vendor=ingress-only")
	r.Header.Set("Baggage", "tenant=ingress-only")
	return c.RoundTripper.RoundTrip(r)
}

func TestInstalledPeerVerifiesTLS(t *testing.T) {
	leaf := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(leaf.Close)
	roots := x509.NewCertPool()
	roots.AddCert(leaf.Certificate())
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: leaf.TLS.Certificates, MinVersion: tls.VersionTLS12,
	})))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	for _, tc := range []struct {
		name, serverName, wantError string
		roots                       *x509.CertPool
	}{
		{name: "trusted", serverName: "peer.example.com", roots: roots},
		{name: "wrong name", serverName: "wrong.invalid", roots: roots, wantError: "wrong.invalid"},
		{name: "untrusted", serverName: "peer.example.com", roots: x509.NewCertPool(), wantError: "unknown authority"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			conn, err := dialInstalledPeer(listener.Addr().String(), &tls.Config{
				RootCAs: tc.roots, ServerName: tc.serverName, MinVersion: tls.VersionTLS12,
				VerifyConnection: config.VerifyPeerLeaf(leaf.Certificate()),
			})
			mustWork(t, err)
			t.Cleanup(func() { mustWork(t, conn.Close()) })
			response, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
			if tc.wantError == "" {
				mustWork(t, err)
				if response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
					t.Fatalf("trusted peer health = %v, want SERVING", response)
				}
			} else if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "certificate") || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("peer TLS error = %v, want Unavailable with certificate error containing %q", err, tc.wantError)
			}
		})
	}
}
