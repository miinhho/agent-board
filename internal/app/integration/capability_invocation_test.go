package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/apptest"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCapabilityInvocationIndependentOfPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const namespace = "tenant"
	f := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, f.dir)
	createInstalledNamespaces(t, ctx, store, admin, namespace)
	operator := identity.Actor{Namespace: namespace, Principal: addInstalledPrincipal(t, ctx, store, admin, "operator", identity.User, namespace, access.Operator)}
	other := addInstalledPrincipal(t, ctx, store, admin, "other", identity.User, namespace, access.Member)
	token := issueInstalledBearer(t, ctx, store, admin, "operator", operator.Principal)
	otherToken := issueInstalledBearer(t, ctx, store, admin, "other", other)
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	rpc := rpcauth.Outgoing(ctx, token)
	var requests atomic.Int32
	var invalidOutput atomic.Bool
	provider := mcp.NewServer(&mcp.Implementation{Name: "provider"}, nil)
	provider.AddTool(&mcp.Tool{Name: "internal_lookup", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var query struct{ Key string }
		if err := json.Unmarshal(req.Params.Arguments, &query); err != nil {
			return nil, err
		}
		if query.Key == "content-only" {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: query.Key}, &mcp.ImageContent{MIMEType: "image/png", Data: []byte{1, 2, 3}}}}, nil
		}
		value := map[string]string{"answer": query.Key}
		if invalidOutput.Load() {
			value = map[string]string{"wrong": query.Key}
		}
		return &mcp.CallToolResult{StructuredContent: value, Content: []mcp.Content{&mcp.TextContent{Text: "lookup"}, &mcp.ImageContent{MIMEType: "image/png", Data: []byte{1, 2, 3}}}}, nil
	})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return provider }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	const upstreamCA = "mcp-upstream.pem"
	server := f.serveTrustedEndpoint(upstreamCA, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); handler.ServeHTTP(w, r) }))
	accessRPC, gatewayRPC, web := f.listener("access"), f.listener("gateway"), f.listener("gateway-http")
	_, path, _ := f.gatewayManifests(false, authority, accessRPC, gatewayRPC, installedFields{
		"database": installedDatabase("gateway"), "http": web, "upstream_ca": upstreamCA,
		"mcp_paths": map[string]mcphttp.Route{"/mcp": {Namespace: namespace, VirtualServerID: "catalog"}},
	}, nil)
	defer f.start(ctx, path)()
	clientTLS := f.clientTLS()
	client := gatewayv1.NewGatewayServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, clientTLS))
	_, err := client.PutUpstream(rpc, &gatewayv1.PutUpstreamRequest{Namespace: operator.Namespace, Upstream: &gatewayv1.Upstream{Id: "provider", Protocol: gatewayv1.Protocol_PROTOCOL_MCP, Endpoint: server.URL}}, grpc.WaitForReady(true))
	mustWork(t, err)
	capability := &gatewayv1.Capability{Id: "lookup", Revision: "public-2", Permission: "read", Protocol: gatewayv1.Protocol_PROTOCOL_MCP, UpstreamId: "provider", UpstreamTool: "internal_lookup", InputSchemaJson: []byte(`{"type":"object","required":["key"],"properties":{"key":{"type":"string"}}}`), OutputSchemaJson: []byte(`{"type":"object","required":["answer"],"properties":{"answer":{"type":"string"}}}`)}
	_, err = client.PutCapability(rpc, &gatewayv1.PutCapabilityRequest{Namespace: operator.Namespace, Capability: capability})
	mustWork(t, err)
	grant := func(allowed bool) {
		t.Helper()
		_, err := client.SetGrant(rpc, &gatewayv1.SetGrantRequest{Namespace: operator.Namespace, Allowed: allowed, Grant: &gatewayv1.Grant{PrincipalKind: "user", SubjectId: operator.SubjectID, Permission: "read"}})
		mustWork(t, err)
	}
	grant(true)
	discovery, err := client.ListCapabilities(rpc, &gatewayv1.ListCapabilitiesRequest{Namespace: operator.Namespace})
	mustWork(t, err)
	if len(discovery.Capabilities) != 1 {
		t.Fatalf("unpublished discovery: %v", discovery.Capabilities)
	}
	found := discovery.Capabilities[0]
	if found.Id != capability.Id || found.Revision != capability.Revision || !bytes.Equal(found.InputSchemaJson, capability.InputSchemaJson) || !bytes.Equal(found.OutputSchemaJson, capability.OutputSchemaJson) {
		t.Fatalf("discovered wrong contract: %v", found)
	}
	invocation := &gatewayv1.InvokeCapabilityRequest{Namespace: operator.Namespace, CapabilityId: found.Id, Revision: found.Revision, InputJson: []byte(`{"key":"from input"}`)}
	direct, err := client.InvokeCapability(rpc, invocation)
	mustWork(t, err)
	if direct.GetFailed() || string(direct.GetOutputJson()) != `{"answer":"from input"}` {
		t.Fatalf("direct result %v", direct)
	}
	publish := func(visible bool) {
		t.Helper()
		v := &gatewayv1.VirtualServer{Id: "catalog"}
		if visible {
			v.Tools = []*gatewayv1.ToolBinding{{Alias: "search", CapabilityId: "lookup", Revision: "public-2"}}
		}
		_, err := client.PutVirtualServer(rpc, &gatewayv1.PutVirtualServerRequest{Namespace: operator.Namespace, VirtualServer: v})
		mustWork(t, err)
	}
	publish(true)
	connect := func(tok string) *mcp.ClientSession {
		t.Helper()
		base := &http.Transport{TLSClientConfig: clientTLS}
		t.Cleanup(base.CloseIdleConnections)
		s, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, nil).Connect(ctx, &mcp.StreamableClientTransport{Endpoint: "https://" + web.GRPC + "/mcp", HTTPClient: &http.Client{Transport: &apptest.BearerTransport{Base: base, Bearer: tok}}, DisableStandaloneSSE: true}, nil)
		mustWork(t, err)
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	session, ungranted := connect(token), connect(otherToken)
	tools, err := session.ListTools(ctx, nil)
	mustWork(t, err)
	if len(tools.Tools) != 1 || tools.Tools[0].Name != "search" || tools.Tools[0].OutputSchema == nil {
		t.Fatalf("MCP did not project the registered schema: %v", tools.Tools)
	}
	params := &mcp.CallToolParams{Name: "search", Arguments: json.RawMessage(invocation.InputJson)}
	visible, err := session.CallTool(ctx, params)
	mustWork(t, err)
	raw, err := json.Marshal(visible.StructuredContent)
	mustWork(t, err)
	if !bytes.Equal(raw, direct.OutputJson) || visible.IsError || len(visible.Content) != 2 {
		t.Fatalf("MCP result %v != direct result %s", visible, direct.OutputJson)
	}
	if image, ok := visible.Content[1].(*mcp.ImageContent); !ok || !bytes.Equal(image.Data, []byte{1, 2, 3}) {
		t.Fatalf("lost provider image: %v", visible.Content)
	}
	deniedAlias := func(s *mcp.ClientSession) {
		t.Helper()
		_, err := s.CallTool(ctx, params)
		var e *jsonrpc.Error
		if !errors.As(err, &e) || e.Code != jsonrpc.CodeInvalidParams {
			t.Fatalf("expected unknown alias: %v", err)
		}
	}
	deniedBoth := func(c context.Context, s *mcp.ClientSession) {
		t.Helper()
		before := requests.Load()
		_, err := client.InvokeCapability(c, invocation)
		if status.Code(err) != codes.NotFound {
			t.Fatalf("expected unknown capability: %v", err)
		}
		deniedAlias(s)
		if requests.Load() != before {
			t.Fatal("denial contacted provider")
		}
	}
	deniedBoth(rpcauth.Outgoing(ctx, otherToken), ungranted)
	publish(false)
	before := requests.Load()
	deniedAlias(session)
	if requests.Load() != before {
		t.Fatal("unpublished alias contacted provider")
	}
	direct, err = client.InvokeCapability(rpc, invocation)
	mustWork(t, err)
	if !bytes.Equal(direct.OutputJson, raw) {
		t.Fatalf("unpublishing changed direct output: %s", direct.OutputJson)
	}
	t.Run("content-only output retains native blocks and satisfies the published contract", func(t *testing.T) {
		c := &gatewayv1.Capability{Id: "blocks", Revision: "r1", Permission: capability.Permission,
			Protocol: capability.Protocol, UpstreamId: capability.UpstreamId, UpstreamTool: capability.UpstreamTool,
			InputSchemaJson: capability.InputSchemaJson, OutputSchemaJson: []byte(`{"type":"object","required":["content"],"properties":{"content":{"type":"array","minItems":2}}}`)}
		_, err := client.PutCapability(rpc, &gatewayv1.PutCapabilityRequest{Namespace: operator.Namespace, Capability: c})
		mustWork(t, err)
		_, err = client.PutVirtualServer(rpc, &gatewayv1.PutVirtualServerRequest{Namespace: operator.Namespace, VirtualServer: &gatewayv1.VirtualServer{Id: "catalog", Tools: []*gatewayv1.ToolBinding{{Alias: "published-blocks", CapabilityId: c.Id, Revision: c.Revision}}}})
		mustWork(t, err)
		input := json.RawMessage(`{"key":"content-only"}`)
		res, err := client.InvokeCapability(rpc, &gatewayv1.InvokeCapabilityRequest{Namespace: operator.Namespace, CapabilityId: c.Id, Revision: c.Revision, InputJson: input})
		mustWork(t, err)
		var expected map[string]any
		mustWork(t, json.Unmarshal(res.OutputJson, &expected))
		reply, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "published-blocks", Arguments: input})
		mustWork(t, err)
		if res.Failed || reply.IsError || !reflect.DeepEqual(reply.StructuredContent, expected) || len(reply.Content) != 2 {
			t.Fatalf("alias result %+v does not match direct result %s", reply, res.OutputJson)
		}
		text, ok := reply.Content[0].(*mcp.TextContent)
		image, isImage := reply.Content[1].(*mcp.ImageContent)
		if !ok || text.Text != "content-only" || !isImage || image.MIMEType != "image/png" || !bytes.Equal(image.Data, []byte{1, 2, 3}) {
			t.Fatalf("lost native blocks: %+v", reply.Content)
		}
	})
	publish(true)
	before = requests.Load()
	_, err = client.InvokeCapability(rpc, &gatewayv1.InvokeCapabilityRequest{Namespace: operator.Namespace, CapabilityId: "lookup", Revision: "public-2", InputJson: []byte(`{"key":42}`)})
	if status.Code(err) != codes.InvalidArgument || requests.Load() != before {
		t.Fatalf("invalid public input reached backend: %v", err)
	}
	invalidOutput.Store(true)
	if _, err = client.InvokeCapability(rpc, invocation); err == nil {
		t.Fatal("invalid public output returned as success")
	}
	if _, err = session.CallTool(ctx, params); err == nil {
		t.Fatal("alias ignored public output contract")
	}
	grant(false)
	deniedBoth(rpc, session)
}
