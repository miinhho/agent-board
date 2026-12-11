package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
)

func TestDirectPeerTransport(t *testing.T) {
	// net/http caches its proxy environment lookup across clients in a process.
	const child = "AGENT_BOARD_TEST_DIRECT_PEER_CHILD"
	if os.Getenv(child) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		binary, err := os.Executable()
		mustWork(t, err)
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestDirectPeerTransport$", "-test.v")
		cmd.Env = append(cmd.Environ(), child+"=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated proxy test: %v\n%s", err, output)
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

	t.Run("gateway", func(t *testing.T) { checkDirectGateway(t, &proxyHits) })
	t.Run("grpc", func(t *testing.T) { checkDirectGRPC(t, &proxyHits) })
}

func checkDirectGateway(t *testing.T, proxyHits *atomic.Int32) {
	for _, tc := range []struct {
		name                      string
		spansEnabled, verifyMount bool
	}{
		{"plain", false, false},
		{"plain-traced", true, false},
		{"verification-mount", false, true},
		{"verification-mount-traced", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spansEnabled := tc.spansEnabled
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			mcpServer := mcp.NewServer(&mcp.Implementation{Name: "direct-peer-fixture"}, nil)
			mcpServer.AddTool(&mcp.Tool{Name: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "direct MCP"}}}, nil
			})
			// Only the fixture uses a non-loopback Host on its local listener.
			mcpHandler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return mcpServer }, &mcp.StreamableHTTPOptions{
				Stateless: true, JSONResponse: true, DisableLocalhostProtection: true,
			})
			var mcpCalls, a2aCalls atomic.Int32
			requestStarted, requestCanceled := make(chan struct{}), make(chan struct{})
			upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.TLS == nil || r.TLS.ServerName != "peer.example.com" {
					t.Error("did not negotiate TLS for the configured authority")
				}
				got := tracecontext.Parse(r.Header.Get(tracecontext.Header))
				if got.IsValid() != spansEnabled || r.Header.Get("Authorization") != "" || r.Header.Get("Tracestate") != "" || r.Header.Get("Baggage") != "" {
					t.Errorf("unexpected %s upstream context", r.URL.Path)
				}
				switch r.URL.Path {
				case "/mcp":
					mcpCalls.Add(1)
					mcpHandler.ServeHTTP(w, r)
				case "/a2a":
					a2aCalls.Add(1)
					var call struct{ ID, Params json.RawMessage }
					if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
						t.Error(err)
						return
					}
					if strings.Contains(string(call.Params), "cancel-request") {
						close(requestStarted)
						select {
						case <-r.Context().Done():
							close(requestCanceled)
						case <-ctx.Done():
						}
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

			actor := identity.Actor{Namespace: "direct-peer", Principal: identity.Principal{SubjectID: "operator", Kind: identity.User}}
			token := strings.Repeat("d", 32)
			settings := fixtureAdmission(serviceSettings{
				DataDir: t.TempDir(),
				Gateway: &gatewaySettings{HTTPListen: "127.0.0.1:0",
					MCP: map[string]mcpRoute{"/mcp": {Namespace: actor.Namespace, VirtualServerID: "mcp-tools"}},
					A2A: map[string]a2aRoute{"/a2a": {Namespace: actor.Namespace, CapabilityID: "a2a-cap"}},
				},
			}, []fixtureCredential{{Token: token, Principal: actor}}, actor)
			if tc.verifyMount {
				settings.Gateway.A2AOperator = &a2aOperatorSettings{IndexPath: "/ops/a2a"}
			}
			recorder := tracetest.NewSpanRecorder()
			observations := &telemetry{}
			if spansEnabled {
				observations.traceProvider = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			}
			var web *gatewayHTTP
			gateway := gatewayv1.NewGatewayServiceClient(testConnection(t, startRole(t, Gateway, settings,
				fx.Populate(&web), fx.Replace(observations), fx.Decorate(func(tr gatewayDirectTransport) gatewayDirectTransport {
					roots := x509.NewCertPool()
					roots.AddCert(upstream.Certificate())
					tr.TLSClientConfig = &tls.Config{RootCAs: roots}
					directDial := tr.DialContext
					tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
						// Redirect only the fixture's configured origin; the real
						// proxy stays reachable if a caller selects it by mistake.
						if addr == authority {
							addr = upstream.Listener.Addr().String()
						}
						return directDial(ctx, network, addr)
					}
					return tr
				}),
			)))
			bindTelemetryRoutes(t, rpcauth.Outgoing(ctx, token), gateway, origin, actor)
			ingress := "http://" + web.address.String()
			session, err := mcp.NewClient(&mcp.Implementation{Name: "fixture-caller"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
				Endpoint: ingress + "/mcp", HTTPClient: &http.Client{Transport: joinedClientTransport{token: token}}, DisableStandaloneSSE: true,
			}, nil)
			mustWork(t, err)
			defer func() { _ = session.Close() }()
			mcpResult, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "echo", Arguments: map[string]any{}})
			mustWork(t, err)
			if len(mcpResult.Content) != 1 || mcpResult.Content[0].(*mcp.TextContent).Text != "direct MCP" || mcpCalls.Load() == 0 {
				t.Fatalf("MCP fixture response was not relayed: %v", mcpResult)
			}
			invoke := func(callCtx context.Context, id string) (string, error) {
				payload := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":%q,"role":"ROLE_USER","parts":[{"text":%q}]}}}`, id, id)
				r, err := http.NewRequestWithContext(callCtx, http.MethodPost, ingress+"/a2a", strings.NewReader(payload))
				if err != nil {
					return "", err
				}
				addJoinedHeaders(r, token)
				r.Header.Set("A2A-Version", "1.0")
				r.Header.Set("Content-Type", "application/json")
				reply, err := http.DefaultClient.Do(r)
				if err != nil {
					return "", err
				}
				defer func() { _ = reply.Body.Close() }()
				body, err := io.ReadAll(io.LimitReader(reply.Body, 8192))
				return string(body), err
			}
			body, err := invoke(ctx, "direct-request")
			mustWork(t, err)
			if !strings.Contains(body, "direct A2A") || a2aCalls.Load() != 1 {
				t.Fatalf("A2A fixture response was not relayed: %s", body)
			}
			callCtx, stopCall := context.WithCancel(ctx)
			defer stopCall()
			result := make(chan error, 1)
			go func() { _, err := invoke(callCtx, "cancel-request"); result <- err }()
			select {
			case <-requestStarted:
			case <-ctx.Done():
				t.Fatal("cancelable A2A request never reached the fixture")
			}
			stopCall()
			select {
			case <-requestCanceled:
			case <-ctx.Done():
				t.Fatal("the HTTPS upstream did not see request cancellation")
			}
			mustWork(t, ctx.Err())
			if err := <-result; err == nil {
				t.Fatal("canceled request returned success")
			}
			for _, name := range []string{"gateway.mcp.upstream", "gateway.a2a.upstream"} {
				found := false
				for _, span := range recorder.Ended() {
					if span.Name() == name && span.Parent().IsValid() {
						found = true
						break
					}
				}
				if found != spansEnabled {
					t.Errorf("span %s was present=%t", name, found)
				}
			}
			if proxyHits.Load() != before+1 {
				t.Fatal("a Gateway route consulted the ambient proxy")
			}
		})
	}
}

func checkDirectGRPC(t *testing.T, proxyHits *atomic.Int32) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	leaf := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(leaf.Close)
	roots := x509.NewCertPool()
	roots.AddCert(leaf.Certificate())
	// Confine the fixture CA to this child; exercise the same system-root
	// verifier used by dialService without touching the machine trust store.
	t.Setenv("GODEBUG", os.Getenv("GODEBUG")+",x509usefallbackroots=1")
	x509.SetFallbackRoots(roots)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: leaf.TLS.Certificates})))
	healthpb.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	port := fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)
	target := net.JoinHostPort("peer.example.com", port)
	before := proxyHits.Load()
	ambient, err := grpc.NewClient(target, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{RootCAs: roots})))
	mustWork(t, err)
	t.Cleanup(func() { _ = ambient.Close() })
	_, err = healthpb.NewHealthClient(ambient).Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.Unavailable || proxyHits.Load() != before+1 {
		t.Fatalf("gRPC proxy positive control did not reach the decoy: %v, hits=%d", err, proxyHits.Load()-before)
	}
	for _, tc := range []struct {
		name, host string
		want       codes.Code
	}{
		{"trusted", "peer.example.com", codes.OK},
		{"wrong name", "wrong.invalid", codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Use the real gRPC resolver/dial pipeline, replacing only DNS.
			builder := manual.NewBuilderWithScheme("dns")
			builder.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: listener.Addr().String()}}})
			conn, err := dialService("tls://"+net.JoinHostPort(tc.host, port), grpc.WithResolvers(builder))
			mustWork(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			response, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
			if status.Code(err) != tc.want || tc.want == codes.OK && response.GetStatus() != healthpb.HealthCheckResponse_SERVING || tc.want != codes.OK && !strings.Contains(err.Error(), "certificate") {
				t.Fatalf("gRPC TLS request = %v, %v; want %v", response, err, tc.want)
			}
		})
	}
	if proxyHits.Load() != before+1 {
		t.Fatal("a gRPC peer consulted the ambient proxy")
	}
}
