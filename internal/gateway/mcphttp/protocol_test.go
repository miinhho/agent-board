package mcphttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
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
	session := connectMCPFixture(t, endpoint, modernProtocol, nil)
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
			var wireCalls atomic.Int32
			session := connectMCPFixture(t, endpoint, version, validateResultWire(version, &wireCalls))
			listed, err := session.ListTools(t.Context(), nil)
			must(t, err)
			schemas := make(map[string]any, len(listed.Tools))
			for _, tool := range listed.Tools {
				schemas[tool.Name] = tool.OutputSchema
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					outputSchema, listed := schemas[tc.name]
					if !listed {
						t.Fatalf("alias %q was not listed for %s", tc.name, version)
					}
					result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tc.name})
					must(t, err)
					wantBlocks := blocks
					if version == legacyProtocol && tc.kind != "object" {
						if result.StructuredContent != nil || outputSchema != nil {
							t.Fatalf("old protocol received structured %s or its schema: %+v", tc.kind, result)
						}
						wantBlocks = append(append([]mcp.Content(nil), blocks...), &mcp.TextContent{Text: tc.output})
					} else {
						got, err := json.Marshal(result.StructuredContent)
						must(t, err)
						schema, ok := outputSchema.(map[string]any)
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
			if got := wireCalls.Load(); got != int32(len(cases)) {
				t.Fatalf("validated %d successful result envelopes, want %d", got, len(cases))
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
	store, err := storage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "registry.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	svc := gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == actor })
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

func connectMCPFixture(t *testing.T, endpoint, version string, transport http.RoundTripper) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "fixture-client"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint: endpoint, DisableStandaloneSSE: true, HTTPClient: &http.Client{Transport: transport},
	}, &mcp.ClientSessionOptions{ProtocolVersion: version})
	must(t, err)
	t.Cleanup(func() { must(t, session.Close()) })
	if got := session.InitializeResult().ProtocolVersion; got != version {
		t.Fatalf("negotiated protocol version = %q, want %s", got, version)
	}
	return session
}

// Validate the actual JSON response, not the installed SDK's version-tolerant
// decoded result. Return an error for a result the negotiated client cannot use.
func validateResultWire(version string, calls *atomic.Int32) http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil || resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" {
			return resp, err
		}
		raw, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		var wire struct {
			Result struct {
				Content, StructuredContent, ResultType json.RawMessage
				Tools                                  []struct {
					Name         string
					OutputSchema *struct{ Type string }
				}
			}
		}
		if err := json.Unmarshal(raw, &wire); err != nil {
			return nil, err
		}
		if result := wire.Result; len(result.Content) != 0 {
			calls.Add(1)
			switch {
			case version == legacyProtocol && len(result.ResultType) != 0:
				return nil, fmt.Errorf("legacy result carried resultType %s", result.ResultType)
			case version == modernProtocol && string(result.ResultType) != `"complete"`:
				return nil, fmt.Errorf("modern result carried resultType %s, want complete", result.ResultType)
			case version == legacyProtocol && len(result.StructuredContent) > 0 && result.StructuredContent[0] != '{':
				return nil, fmt.Errorf("legacy client rejected non-object structured content %s", result.StructuredContent)
			}
		}
		if version == legacyProtocol {
			for _, tool := range wire.Result.Tools {
				if tool.OutputSchema != nil && tool.OutputSchema.Type != "object" {
					return nil, fmt.Errorf("legacy client rejected output schema for %s", tool.Name)
				}
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(raw))
		return resp, nil
	})
}
