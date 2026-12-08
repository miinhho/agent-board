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
)

func TestStreamableHTTPProjectsAndCallsOnlyAuthorizedAliases(t *testing.T) {
	ctx := t.Context()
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
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("X-Tenant") != "" || r.URL.RawQuery != "" || r.URL.Path != "/provider" {
			t.Errorf("unexpected endpoint or caller authority at upstream: %s %s", r.Method, r.URL)
		}
		upstreamHTTP.ServeHTTP(w, r)
	}))
	t.Cleanup(provider.Close)

	operator := identity.Principal{TenantID: "tenant", SubjectID: "operator", Kind: identity.Workload}
	alice := identity.Principal{TenantID: "tenant", SubjectID: "alice", Kind: identity.User}
	store, err := gateway.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	svc := gateway.NewService(store, func(p identity.Principal) bool { return p == operator })
	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.MCP, Endpoint: provider.URL + "/provider"}))
	for _, c := range []gateway.Capability{
		{ID: "echo", UpstreamID: "provider", Protocol: gateway.MCP, UpstreamTool: "z-echo", Permission: "tool.read"},
		{ID: "denied", UpstreamID: "provider", Protocol: gateway.MCP, UpstreamTool: "m-denied", Permission: "tool.secret"},
		{ID: "unselected", UpstreamID: "provider", Protocol: gateway.MCP, UpstreamTool: "a-unselected", Permission: "tool.read"},
	} {
		must(t, svc.PutCapability(ctx, operator, c))
	}
	must(t, svc.PutVirtualServer(ctx, operator, gateway.VirtualServer{ID: "virtual", Tools: []gateway.ToolBinding{
		{Alias: "stable.echo", CapabilityID: "echo"}, {Alias: "denied", CapabilityID: "denied"},
	}}))
	grant := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "tool.read"}
	must(t, svc.SetGrant(ctx, operator, grant, true))
	handler, err := mcphttp.NewHandler(svc, "virtual", resolve)
	must(t, err)
	gatewayServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer alice-fixture" {
			r = r.WithContext(context.WithValue(r.Context(), principalKey{}, alice))
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(gatewayServer.Close)

	unauthenticated := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/mcp", nil)
	request.Header.Set("X-Tenant", alice.TenantID)
	handler.ServeHTTP(unauthenticated, request)
	if unauthenticated.Code != http.StatusUnauthorized {
		t.Fatalf("missing authenticated principal: HTTP %d", unauthenticated.Code)
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "fixture-client", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: gatewayServer.URL, HTTPClient: &http.Client{Transport: clientTransport{}}, DisableStandaloneSSE: true,
	}, nil)
	must(t, err)
	t.Cleanup(func() { must(t, session.Close()) })
	if got := session.InitializeResult().ProtocolVersion; got != "2025-11-25" {
		t.Fatalf("negotiated protocol version = %q, want 2025-11-25", got)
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
	listed, err := session.ListTools(ctx, nil)
	must(t, err)
	if len(listed.Tools) != 1 || listed.Tools[0].Name != "stable.echo" || listed.Tools[0].Description != "fixture z-echo" {
		t.Fatalf("unexpected tools from paginated upstream: %+v", listed.Tools)
	}
	input, err := json.Marshal(listed.Tools[0].InputSchema)
	must(t, err)
	if string(input) != `{"properties":{"text":{"type":"string"}},"type":"object"}` {
		t.Fatalf("unexpected projected input schema: %s", input)
	}
	must(t, svc.SetGrant(ctx, operator, grant, false))
	callsBefore = upstreamRequests.Load()
	_, err = session.CallTool(ctx, &mcp.CallToolParams{Name: "stable.echo"})
	assertInvalidParams(t, err)
	listed, err = session.ListTools(ctx, nil)
	must(t, err)
	if len(listed.Tools) != 0 || calls.Load() != 1 || upstreamRequests.Load() != callsBefore {
		t.Fatalf("revocation after discovery: listed=%d invoked=%d upstream=%d→%d", len(listed.Tools), calls.Load(), callsBefore, upstreamRequests.Load())
	}
}

type principalKey struct{}

func resolve(ctx context.Context) (identity.Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(identity.Principal)
	return p, ok
}

type clientTransport struct{}

func (clientTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer alice-fixture")
	r.Header.Set("Cookie", "caller=authority")
	r.Header.Set("X-Tenant", "forged-tenant")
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
