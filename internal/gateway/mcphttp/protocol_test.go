package mcphttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestIncompleteUpstreamToolCallIsNotContinued(t *testing.T) {
	var calls atomic.Int32
	upstream := mcp.NewServer(&mcp.Implementation{Name: "provider"}, &mcp.ServerOptions{SupportedProtocolVersions: []string{modernProtocol}})
	upstream.AddTool(&mcp.Tool{Name: "read", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			calls.Add(1)
			if req.Params.RequestState == "" {
				return &mcp.CallToolResult{RequestState: "continue"}, nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "second round executed"}}}, nil
		})
	svc, actor, endpoint := gatewayMCPFixture(t, upstream,
		[]gateway.Capability{{ID: "read", UpstreamTool: "read"}},
		[]gateway.ToolBinding{{Alias: "published", CapabilityID: "read"}})
	session := connectMCPFixture(t, endpoint, modernProtocol)
	result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: "published"})
	var wire *jsonrpc.Error
	if result != nil || !errors.As(err, &wire) || wire.Code != jsonrpc.CodeInternalError || calls.Load() != 1 {
		t.Fatalf("incomplete result was not rejected after exactly one tool call: result=%+v err=%v calls=%d", result, err, calls.Load())
	}
	_, err = mcphttp.CallTool(t.Context(), svc, actor, "catalog", "published", nil)
	if !errors.Is(err, gateway.ErrUpstream) || calls.Load() != 2 {
		t.Fatalf("direct alias call did not reject the incomplete result: err=%v total calls=%d", err, calls.Load())
	}
}

func TestToolOutputUsesNegotiatedMCPVersion(t *testing.T) {
	const objectSchema = `{"type":"object"}`
	cases := []struct {
		name, kind, output string
	}{
		{"array", "array", `[9007199254740993,"answer"]`},
		{"null", "null", `null`},
		{"object", "object", `{"answer":42}`},
	}
	blocks := []mcp.Content{
		&mcp.TextContent{Text: "provider text"},
		&mcp.ImageContent{MIMEType: "image/png", Data: []byte{1, 2}},
		&mcp.AudioContent{MIMEType: "audio/wav", Data: []byte{3, 4}},
		&mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "fixture://resource", MIMEType: "text/plain", Text: "provider resource"}},
	}
	upstream := mcp.NewServer(&mcp.Implementation{Name: "provider"}, &mcp.ServerOptions{SupportedProtocolVersions: []string{modernProtocol}})
	capabilities := []gateway.Capability{{ID: "checked", Revision: "r1", InputSchema: objectSchema, OutputSchema: objectSchema, UpstreamTool: "array"}}
	bindings := []gateway.ToolBinding{{Alias: "checked", CapabilityID: "checked", Revision: "r1"}}
	for _, tc := range cases {
		upstream.AddTool(&mcp.Tool{Name: tc.name, InputSchema: json.RawMessage(objectSchema), OutputSchema: map[string]any{"type": tc.kind}},
			func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{Content: blocks, StructuredContent: json.RawMessage(tc.output)}, nil
			})
		capabilities = append(capabilities, gateway.Capability{ID: tc.name, UpstreamTool: tc.name})
		bindings = append(bindings, gateway.ToolBinding{Alias: tc.name, CapabilityID: tc.name})
	}
	svc, actor, endpoint := gatewayMCPFixture(t, upstream, capabilities, bindings)
	invoker := gateway.Invoker{Service: svc, Upstream: mcphttp.Adapter{}.InvokeUpstream}
	canonical, err := invoker.InvokeAlias(t.Context(), actor, "catalog", "array", nil)
	must(t, err)
	if canonical.Failed || string(canonical.Output) != cases[0].output {
		t.Fatalf("canonical output was changed: %+v", canonical)
	}
	if _, err := invoker.InvokeCapability(t.Context(), actor, "checked", "r1", nil); !errors.Is(err, gateway.ErrUpstream) {
		t.Fatalf("canonical object schema accepted non-object output: %v", err)
	}

	for _, version := range []string{legacyProtocol, modernProtocol} {
		t.Run(version, func(t *testing.T) {
			session := connectMCPFixture(t, endpoint, version)
			listed, err := session.ListTools(t.Context(), nil)
			must(t, err)
			schemas := make(map[string]any, len(listed.Tools))
			for _, tool := range listed.Tools {
				schemas[tool.Name] = tool.OutputSchema
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tc.name})
					must(t, err)
					wantBlocks := blocks
					if version == legacyProtocol && tc.kind != "object" {
						if result.StructuredContent != nil || schemas[tc.name] != nil {
							t.Fatalf("old protocol received structured %s or its schema: %+v", tc.kind, result)
						}
						wantBlocks = append(append([]mcp.Content(nil), blocks...), &mcp.TextContent{Text: tc.output})
					} else {
						got, err := json.Marshal(result.StructuredContent)
						must(t, err)
						schema, ok := schemas[tc.name].(map[string]any)
						if string(got) != tc.output || !ok || schema["type"] != tc.kind {
							t.Fatalf("structured content = %s, schema = %v, want %s with type %s", got, schema, tc.output, tc.kind)
						}
					}
					if result.IsError || !reflect.DeepEqual(result.Content, wantBlocks) {
						t.Fatalf("native content changed: got %+v, want %+v", result.Content, wantBlocks)
					}
				})
			}
			_, err = session.CallTool(t.Context(), &mcp.CallToolParams{Name: "checked"})
			var wire *jsonrpc.Error
			if !errors.As(err, &wire) || wire.Code != jsonrpc.CodeInternalError {
				t.Fatalf("published object schema accepted non-object output: %v", err)
			}
		})
	}
}

func serveMCPFixture(t *testing.T, server *mcp.Server) *httptest.Server {
	t.Helper()
	httpServer := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
	t.Cleanup(httpServer.Close)
	return httpServer
}

func gatewayMCPFixture(t *testing.T, upstream *mcp.Server, capabilities []gateway.Capability, tools []gateway.ToolBinding) (*gateway.Service, identity.Actor, string) {
	t.Helper()
	ctx := t.Context()
	actor := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "caller", Kind: identity.User}}
	store, err := gateway.OpenSQLite(ctx, filepath.Join(t.TempDir(), "registry.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	svc := gateway.NewService(store, func(p identity.Actor) bool { return p == actor })
	provider := serveMCPFixture(t, upstream)
	must(t, svc.PutUpstream(ctx, actor, gateway.Upstream{ID: "provider", Protocol: gateway.MCP, Endpoint: provider.URL}))
	grant := gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: "read"}
	for _, c := range capabilities {
		c.UpstreamID, c.Protocol, c.Permission = "provider", gateway.MCP, grant.Permission
		must(t, svc.PutCapability(ctx, actor, c))
	}
	must(t, svc.SetGrant(ctx, actor, grant, true))
	must(t, svc.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: "catalog", Tools: tools}))
	handler, err := mcphttp.NewHandler(svc, "catalog", func(context.Context) (identity.Actor, bool) { return actor, true })
	must(t, err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return svc, actor, server.URL
}

func connectMCPFixture(t *testing.T, endpoint, version string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "fixture-client"}, nil)
	if version == legacyProtocol {
		// The installed SDK decodes any JSON value. Enforce the old client's
		// object-only wire types before passing the result to the caller.
		client.AddSendingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				res, err := next(ctx, method, req)
				if err != nil {
					return nil, err
				}
				switch r := res.(type) {
				case *mcp.CallToolResult:
					if _, ok := r.StructuredContent.(map[string]any); r.StructuredContent != nil && !ok {
						return nil, fmt.Errorf("legacy client rejected structured content of type %T", r.StructuredContent)
					}
				case *mcp.ListToolsResult:
					for _, tool := range r.Tools {
						schema, _ := tool.OutputSchema.(map[string]any)
						if tool.OutputSchema != nil && schema["type"] != "object" {
							return nil, fmt.Errorf("legacy client rejected output schema for %s", tool.Name)
						}
					}
				}
				return res, nil
			}
		})
	}
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: endpoint, DisableStandaloneSSE: true}, &mcp.ClientSessionOptions{ProtocolVersion: version})
	must(t, err)
	t.Cleanup(func() { must(t, session.Close()) })
	if got := session.InitializeResult().ProtocolVersion; got != version {
		t.Fatalf("negotiated protocol version = %q, want %s", got, version)
	}
	return session
}
