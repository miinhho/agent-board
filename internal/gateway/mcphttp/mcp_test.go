package mcphttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel/propagation"
)

const (
	fixtureTraceParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	legacyProtocol     = "2025-11-25"
	modernProtocol     = "2026-07-28"
)

func TestStreamableHTTPProjectsAndCallsOnlyAuthorizedAliases(t *testing.T) {
	ctx := t.Context()
	propagator := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	var upstreamRequests, calls atomic.Int32
	upstream := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, &mcp.ServerOptions{PageSize: 1})
	schema := map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string", "x-mcp-header": "Text"}}}
	for _, name := range []string{"a-unselected", "m-denied", "z-echo"} {
		upstream.AddTool(&mcp.Tool{Name: name, Description: "fixture " + name, InputSchema: schema}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			calls.Add(1)
			if req.Params.Name != "z-echo" || req.Params.Meta["fixtureAuthority"] != nil {
				t.Errorf("upstream call used an unconfigured tool or forwarded caller metadata: %+v", req.Params)
			}
			var payload struct{ Text string }
			if err := json.Unmarshal(req.Params.Arguments, &payload); err != nil {
				return nil, err
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "echo: " + payload.Text}}}, nil
		})
	}
	upstreamHTTP := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return upstream }, &mcp.StreamableHTTPOptions{JSONResponse: true})
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamRequests.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("X-Tenant") != "" ||
			r.Header.Get("Baggage") != "" || r.Header.Get("Tracestate") != "" {
			t.Errorf("caller authority or trace metadata reached upstream: %s %s", r.Method, r.URL)
		}
		if r.Header.Get("X-Transport-Fixture") != "mcp" || r.Header.Get("Traceparent") != fixtureTraceParent {
			t.Errorf("MCP upstream did not receive the transport marker and span identity: %v", r.Header)
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/provider", http.StatusTemporaryRedirect)
			return
		}
		if r.URL.RawQuery != "" || r.URL.Path != "/provider" {
			t.Errorf("unexpected upstream URL: %s %s", r.Method, r.URL)
		}
		http.SetCookie(w, &http.Cookie{Name: "upstream", Value: "must-not-replay", Path: "/"})
		upstreamHTTP.ServeHTTP(w, r)
	}))
	t.Cleanup(provider.Close)

	operator := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "operator", Kind: identity.Workload}}
	alice := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "alice", Kind: identity.User}}
	store, err := gateway.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	svc := gateway.NewService(store, func(p identity.Actor) bool { return p == operator })
	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.MCP, Endpoint: provider.URL + "/provider"}))
	target := gateway.CommandTarget{ID: "format", Revision: "v1"}
	command := &recordingCommand{actor: alice, target: target}
	for _, c := range []gateway.Capability{
		{ID: "echo", UpstreamID: "provider", Protocol: gateway.MCP, UpstreamTool: "z-echo", Permission: "tool.read"},
		{ID: "denied", UpstreamID: "provider", Protocol: gateway.MCP, UpstreamTool: "m-denied", Permission: "tool.secret"},
		{ID: "unselected", UpstreamID: "provider", Protocol: gateway.MCP, UpstreamTool: "a-unselected", Permission: "tool.read"},
		{ID: "format", Command: &target, Permission: "tool.read"},
	} {
		must(t, svc.PutCapability(ctx, operator, c))
	}
	must(t, svc.PutVirtualServer(ctx, operator, gateway.VirtualServer{ID: "virtual", Tools: []gateway.ToolBinding{
		{Alias: "stable.echo", CapabilityID: "echo"}, {Alias: "denied", CapabilityID: "denied"},
		{Alias: "stable.format", CapabilityID: "format"},
	}}))
	grant := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "tool.read"}
	must(t, svc.SetGrant(ctx, operator, grant, true))
	adapter := mcphttp.NewAdapter(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		req = req.Clone(req.Context())
		req.Header.Set("X-Transport-Fixture", "mcp")
		propagator.Inject(req.Context(), propagation.HeaderCarrier(req.Header))
		return http.DefaultTransport.RoundTrip(req)
	}))
	handler, err := adapter.NewHandler(svc, "virtual", resolve, command)
	must(t, err)
	gatewayServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestContext := propagator.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		if r.Header.Get("Authorization") == "Bearer alice-fixture" {
			requestContext = context.WithValue(requestContext, principalKey{}, alice)
		}
		handler.ServeHTTP(w, r.WithContext(requestContext))
	}))
	t.Cleanup(gatewayServer.Close)

	unauthenticated := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/mcp", nil)
	request.Header.Set("X-Tenant", alice.Namespace)
	handler.ServeHTTP(unauthenticated, request)
	if unauthenticated.Code != http.StatusUnauthorized {
		t.Fatalf("missing authenticated principal: HTTP %d", unauthenticated.Code)
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "fixture-client", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: gatewayServer.URL, HTTPClient: &http.Client{Transport: clientTransport{}}, DisableStandaloneSSE: true,
	}, &mcp.ClientSessionOptions{ProtocolVersion: legacyProtocol})
	must(t, err)
	t.Cleanup(func() { must(t, session.Close()) })
	if got := session.InitializeResult().ProtocolVersion; got != legacyProtocol {
		t.Fatalf("negotiated protocol version = %q, want %s", got, legacyProtocol)
	}

	callsBefore := upstreamRequests.Load()
	for _, alias := range []string{"denied", "a-unselected", "z-echo", "../malformed"} {
		_, err := session.CallTool(ctx, &mcp.CallToolParams{Name: alias})
		assertInvalidParams(t, err)
	}
	if sent := upstreamRequests.Load() - callsBefore; sent != 0 {
		t.Fatalf("rejected calls sent %d upstream requests", sent)
	}
	result, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name: "stable.echo", Arguments: json.RawMessage(`{"text":"hello"}`), Meta: mcp.Meta{"fixtureAuthority": "caller-metadata"},
	})
	must(t, err)
	if len(result.Content) != 1 || result.Content[0].(*mcp.TextContent).Text != "echo: hello" {
		t.Fatalf("unexpected forwarded result: %+v", result)
	}
	callsBefore = upstreamRequests.Load()
	result, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "stable.format", Arguments: json.RawMessage(`{"text":"command"}`)})
	must(t, err)
	if len(result.Content) != 1 || result.Content[0].(*mcp.TextContent).Text != "command" || upstreamRequests.Load() != callsBefore {
		t.Fatalf("command did not run exclusively through its provider: %+v", result)
	}
	listed, err := session.ListTools(ctx, nil)
	must(t, err)
	if len(listed.Tools) != 2 || listed.Tools[0].Name != "stable.echo" || listed.Tools[0].Description != "fixture z-echo" || listed.Tools[1].Name != "stable.format" || listed.Tools[1].Description != "format text" {
		t.Fatalf("unexpected tools from paginated upstream: %+v", listed.Tools)
	}
	input, err := json.Marshal(listed.Tools[0].InputSchema)
	must(t, err)
	if string(input) != `{"properties":{"text":{"type":"string"}},"type":"object"}` {
		t.Fatalf("unexpected projected input schema: %s", input)
	}
	direct := propagator.Extract(ctx, propagation.HeaderCarrier(http.Header{
		"Traceparent": {fixtureTraceParent},
		"Tracestate":  {"vendor=ingress-only"},
		"Baggage":     {"tenant=ingress-only"},
	}))
	result, err = adapter.CallTool(direct, svc, alice, "virtual", "stable.echo", json.RawMessage(`{"text":"direct"}`))
	must(t, err)
	if result.StructuredContent != nil || len(result.Content) != 1 || result.Content[0].(*mcp.TextContent).Text != "echo: direct" {
		t.Fatalf("unexpected directly dispatched result: %+v", result)
	}

	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.MCP, Endpoint: provider.URL + "/redirect"}))
	callsBefore = upstreamRequests.Load()
	dispatchedBefore := calls.Load()
	_, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "stable.echo"})
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) || wire.Code != jsonrpc.CodeInternalError || upstreamRequests.Load() <= callsBefore || calls.Load() != dispatchedBefore {
		t.Fatalf("MCP redirect should reach only the registered redirect endpoint: %v (upstream calls = %d)", err, calls.Load()-dispatchedBefore)
	}

	must(t, svc.SetGrant(ctx, operator, grant, false))
	callsBefore = upstreamRequests.Load()
	_, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "stable.echo"})
	assertInvalidParams(t, err)
	_, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "stable.format"})
	assertInvalidParams(t, err)
	listed, err = session.ListTools(ctx, nil)
	must(t, err)
	if len(listed.Tools) != 0 || calls.Load() != 2 || upstreamRequests.Load() != callsBefore || command.invoked.Load() != 1 {
		t.Fatalf("revocation after discovery: listed=%d remote=%d command=%d upstream=%d→%d", len(listed.Tools), calls.Load(), command.invoked.Load(), callsBefore, upstreamRequests.Load())
	}
}

func TestReauthorizeUpstreamAfterHandshake(t *testing.T) {
	for _, operation := range []string{"revoke-direct", "revoke-alias", "rebind-alias", "revoke-during-header-refresh"} {
		t.Run(operation, func(t *testing.T) {
			ctx := t.Context()
			actor := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "alice", Kind: identity.User}}
			store, err := gateway.OpenSQLite(ctx, filepath.Join(t.TempDir(), "registry.sqlite"))
			must(t, err)
			t.Cleanup(func() { must(t, store.Close()) })
			svc := gateway.NewService(store, func(p identity.Actor) bool { return p == actor })
			grant := gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: "read"}
			bind := func(rev string) error {
				return svc.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: "catalog", Tools: []gateway.ToolBinding{{Alias: "published", CapabilityID: "lookup", Revision: rev}}})
			}
			var handshakes, refreshes, calls atomic.Int32
			upstream := mcp.NewServer(&mcp.Implementation{Name: "provider"}, &mcp.ServerOptions{SupportedProtocolVersions: []string{modernProtocol}})
			if operation == "revoke-during-header-refresh" {
				upstream.AddTool(&mcp.Tool{Name: "lookup", InputSchema: json.RawMessage(`{"type":"object","properties":{"value":{"type":"string","x-mcp-header":"Value"}}}`)},
					func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
						return &mcp.CallToolResult{StructuredContent: map[string]string{"output": "unexpected"}}, nil
					})
			}
			upstream.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
				return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
					switch method {
					case "server/discover":
						handshakes.Add(1)
						switch operation {
						case "rebind-alias":
							if err := bind("r2"); err != nil {
								return nil, err
							}
						case "revoke-alias", "revoke-direct":
							if err := svc.SetGrant(ctx, actor, grant, false); err != nil {
								return nil, err
							}
						}
					case "tools/list":
						refreshes.Add(1)
						if err := svc.SetGrant(ctx, actor, grant, false); err != nil {
							return nil, err
						}
					case "tools/call":
						calls.Add(1)
					}
					return next(ctx, method, req)
				}
			})
			server := serveMCPFixture(t, upstream)
			must(t, svc.PutUpstream(ctx, actor, gateway.Upstream{ID: "peer", Protocol: gateway.MCP, Endpoint: server.URL}))
			for _, rev := range []string{"r1", "r2"} {
				must(t, svc.PutCapability(ctx, actor, gateway.Capability{ID: "lookup", Revision: rev, InputSchema: `{"type":"object"}`, OutputSchema: `{"type":"object"}`, Permission: grant.Permission, UpstreamID: "peer", UpstreamTool: "lookup", Protocol: gateway.MCP}))
			}
			must(t, svc.SetGrant(ctx, actor, grant, true))
			must(t, bind("r1"))
			var wantRefreshes int32
			switch operation {
			case "revoke-direct":
				invoker := gateway.Invoker{Service: svc, Upstream: mcphttp.Adapter{}.InvokeUpstream}
				_, err = invoker.InvokeCapability(ctx, actor, "lookup", "r1", nil)
			case "revoke-during-header-refresh":
				wantRefreshes = 1
				_, err = mcphttp.CallTool(ctx, svc, actor, "catalog", "published", json.RawMessage(`{"value":"fixture"}`))
			default:
				_, err = mcphttp.CallTool(ctx, svc, actor, "catalog", "published", nil)
			}
			if !errors.Is(err, gateway.ErrNotFound) || handshakes.Load() != 1 || refreshes.Load() != wantRefreshes || calls.Load() != 0 {
				t.Fatalf("stale dispatch: err=%v handshakes=%d tools/list=%d tools/call=%d", err, handshakes.Load(), refreshes.Load(), calls.Load())
			}
		})
	}
}

type principalKey struct{}

func resolve(ctx context.Context) (identity.Actor, bool) {
	p, ok := ctx.Value(principalKey{}).(identity.Actor)
	return p, ok
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type clientTransport struct{}

func (clientTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer alice-fixture")
	r.Header.Set("Cookie", "caller=authority")
	r.Header.Set("X-Tenant", "forged-tenant")
	r.Header.Set("Traceparent", fixtureTraceParent)
	r.Header.Set("Tracestate", "vendor=ingress-only")
	r.Header.Set("Baggage", "tenant=ingress-only")
	return http.DefaultTransport.RoundTrip(r)
}

func assertInvalidParams(t *testing.T, err error) {
	t.Helper()
	var wire *jsonrpc.Error
	if !errors.As(err, &wire) || wire.Code != jsonrpc.CodeInvalidParams {
		t.Fatalf("expected JSON-RPC invalid params, got %v", err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
