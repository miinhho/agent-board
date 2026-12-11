package grpctransport_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestGatewayManagedPublicationRequiresOperator(t *testing.T) {
	op := identity.Actor{Namespace: "main", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	user := identity.Actor{Namespace: op.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "caller"}}
	opToken, userToken := strings.Repeat("a", 32), strings.Repeat("b", 32)
	g := gatewayRegistryClient(t, map[string]identity.Membership{
		op.Namespace: {Members: []identity.Principal{op.Principal, user.Principal}, Operators: []identity.Principal{op.Principal}},
		"secondary":  {Members: []identity.Principal{op.Principal}},
	}, auth.Credential{Token: opToken, Principal: op.Principal}, auth.Credential{Token: userToken, Principal: user.Principal})
	admin, caller := rpcauth.Outgoing(t.Context(), opToken), rpcauth.Outgoing(t.Context(), userToken)
	_, err := g.PutUpstream(admin, &gatewayv1.PutUpstreamRequest{Namespace: op.Namespace,
		Upstream: &gatewayv1.Upstream{Id: "mcp", Endpoint: "https://example.test/mcp", Protocol: gatewayv1.Protocol_PROTOCOL_MCP}})
	mustWork(t, err)
	for _, id := range []string{"allowed", "hidden"} {
		_, err = g.PutCapability(admin, &gatewayv1.PutCapabilityRequest{Namespace: op.Namespace, Capability: &gatewayv1.Capability{
			Id: id, Revision: "r1", Permission: id, UpstreamId: "mcp", UpstreamTool: id,
			Protocol: gatewayv1.Protocol_PROTOCOL_MCP, InputSchemaJson: []byte(`{"type":"object"}`),
			OutputSchemaJson: []byte(`{"type":"object"}`),
		}})
		mustWork(t, err)
	}
	_, err = g.SetGrant(admin, &gatewayv1.SetGrantRequest{Namespace: op.Namespace, Allowed: true,
		Grant: &gatewayv1.Grant{PrincipalKind: "user", SubjectId: user.SubjectID, Permission: "allowed"}})
	mustWork(t, err)
	publication := &gatewayv1.VirtualServer{Id: "full", Tools: []*gatewayv1.ToolBinding{
		{Alias: "a", CapabilityId: "allowed", Revision: "r1"}, {Alias: "hidden", CapabilityId: "hidden", Revision: "r1"},
	}}
	_, err = g.CreateVirtualServer(admin, &gatewayv1.CreateVirtualServerRequest{Namespace: op.Namespace, VirtualServer: publication})
	mustWork(t, err)
	_, err = g.CreateVirtualServer(admin, &gatewayv1.CreateVirtualServerRequest{Namespace: op.Namespace, VirtualServer: &gatewayv1.VirtualServer{Id: "empty"}})
	mustWork(t, err)
	ids, err := g.ListManagedVirtualServers(admin, &gatewayv1.ListManagedVirtualServersRequest{Namespace: op.Namespace})
	mustWork(t, err)
	if !slices.Equal(ids.GetIds(), []string{"empty", "full"}) {
		t.Fatalf("missing managed publication: %v", ids)
	}
	snapshot, err := g.GetManagedVirtualServer(admin, &gatewayv1.GetManagedVirtualServerRequest{Namespace: op.Namespace, VirtualServerId: publication.Id})
	mustWork(t, err)
	if snapshot.ContentTag == "" || len(snapshot.GetVirtualServer().GetTools()) != 2 {
		t.Fatalf("operator view was not complete: %v", snapshot)
	}
	visible, err := g.ListTools(caller, &gatewayv1.ListToolsRequest{Namespace: op.Namespace, VirtualServerId: publication.Id})
	mustWork(t, err)
	if len(visible.GetTools()) != 1 || visible.GetTools()[0].GetAlias() != "a" {
		t.Fatalf("caller did not receive only its granted alias: %v", visible)
	}
	grants, err := g.ListGrants(admin, &gatewayv1.ListGrantsRequest{Namespace: op.Namespace})
	mustWork(t, err)
	if len(grants.GetGrants()) != 1 || grants.GetGrants()[0].GetSubjectId() != user.SubjectID {
		t.Fatalf("operator did not see configured grant: %v", grants)
	}
	if _, err := g.GetManagedVirtualServer(caller, &gatewayv1.GetManagedVirtualServerRequest{Namespace: op.Namespace, VirtualServerId: publication.Id}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("caller admin read: %v", err)
	}
	if _, err := g.ListGrants(admin, &gatewayv1.ListGrantsRequest{Namespace: "secondary"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("operator read in a namespace where they are only admitted: %v", err)
	}
	if _, err := g.ReplaceVirtualServer(admin, &gatewayv1.ReplaceVirtualServerRequest{Namespace: op.Namespace, VirtualServer: publication}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("replace without a tag: %v", err)
	}
	if _, err := g.CallTool(admin, &gatewayv1.CallToolRequest{Namespace: op.Namespace, VirtualServerId: publication.Id, Alias: "hidden", ArgumentsJson: []byte(`{}`)}); status.Code(err) != codes.NotFound {
		t.Fatalf("operator could invoke without a tool grant: %v", err)
	}
}

func TestGatewayManagedMcpTargets(t *testing.T) {
	main := identity.Actor{Namespace: "main", Principal: identity.Principal{Kind: identity.User, SubjectID: "main-owner"}}
	shared := identity.Actor{Namespace: "shared", Principal: identity.Principal{Kind: identity.User, SubjectID: "shared-owner"}}
	user := identity.Actor{Namespace: "main", Principal: identity.Principal{Kind: identity.User, SubjectID: "invoker"}}
	mainToken, sharedToken, userToken := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("c", 32)
	g := gatewayRegistryClient(t, map[string]identity.Membership{
		main.Namespace:   {Members: []identity.Principal{main.Principal, user.Principal}, Operators: []identity.Principal{main.Principal}},
		shared.Namespace: {Members: []identity.Principal{shared.Principal, main.Principal}, Operators: []identity.Principal{shared.Principal}},
	}, auth.Credential{Token: mainToken, Principal: main.Principal}, auth.Credential{Token: sharedToken, Principal: shared.Principal},
		auth.Credential{Token: userToken, Principal: user.Principal})
	mainCtx := rpcauth.Outgoing(t.Context(), mainToken)
	sharedCtx := rpcauth.Outgoing(t.Context(), sharedToken)
	userCtx := rpcauth.Outgoing(t.Context(), userToken)
	var upstreamRequests atomic.Int32
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamRequests.Add(1)
		http.Error(w, "unexpected request in registry read", http.StatusInternalServerError)
	}))
	t.Cleanup(peer.Close)

	for _, scope := range []struct {
		ctx       context.Context
		namespace string
		tool      string
	}{{mainCtx, main.Namespace, "main.tool"}, {sharedCtx, shared.Namespace, "shared.tool"}} {
		_, err := g.PutUpstream(scope.ctx, &gatewayv1.PutUpstreamRequest{Namespace: scope.namespace,
			Upstream: &gatewayv1.Upstream{Id: "peer", Endpoint: peer.URL, Protocol: gatewayv1.Protocol_PROTOCOL_MCP}})
		mustWork(t, err)
		_, err = g.PutCapability(scope.ctx, &gatewayv1.PutCapabilityRequest{Namespace: scope.namespace, Capability: &gatewayv1.Capability{
			Id: "tool", Permission: "invoke", UpstreamId: "peer", UpstreamTool: scope.tool, Protocol: gatewayv1.Protocol_PROTOCOL_MCP,
		}})
		mustWork(t, err)
	}
	schema := []byte(`{"type":"object"}`)
	for _, revision := range []string{"r2", "r1"} {
		_, err := g.PutCapability(mainCtx, &gatewayv1.PutCapabilityRequest{Namespace: main.Namespace, Capability: &gatewayv1.Capability{
			Id: "tool", Revision: revision, Permission: "hidden", UpstreamId: "peer", UpstreamTool: "main." + revision,
			Protocol: gatewayv1.Protocol_PROTOCOL_MCP, InputSchemaJson: schema, OutputSchemaJson: schema,
		}})
		mustWork(t, err)
	}
	_, err := g.PutCapability(mainCtx, &gatewayv1.PutCapabilityRequest{Namespace: main.Namespace, Capability: &gatewayv1.Capability{
		Id: "offline", Revision: "public-1", Permission: "invoke", InputSchemaJson: schema, OutputSchemaJson: schema,
		Command: &gatewayv1.CommandTarget{Id: "command", Revision: "unregistered"},
	}})
	mustWork(t, err)
	_, err = g.PutUpstream(mainCtx, &gatewayv1.PutUpstreamRequest{Namespace: main.Namespace,
		Upstream: &gatewayv1.Upstream{Id: "agent", Endpoint: "https://example.test/a2a", Protocol: gatewayv1.Protocol_PROTOCOL_A2A}})
	mustWork(t, err)
	_, err = g.PutCapability(mainCtx, &gatewayv1.PutCapabilityRequest{Namespace: main.Namespace, Capability: &gatewayv1.Capability{
		Id: "agent", Permission: "invoke", UpstreamId: "agent", Protocol: gatewayv1.Protocol_PROTOCOL_A2A,
	}})
	mustWork(t, err)
	_, err = g.SetGrant(mainCtx, &gatewayv1.SetGrantRequest{Namespace: main.Namespace, Allowed: true,
		Grant: &gatewayv1.Grant{PrincipalKind: "user", SubjectId: user.SubjectID, Permission: "invoke"}})
	mustWork(t, err)
	_, err = g.CreateVirtualServer(mainCtx, &gatewayv1.CreateVirtualServerRequest{Namespace: main.Namespace, VirtualServer: &gatewayv1.VirtualServer{
		Id: "tools", Tools: []*gatewayv1.ToolBinding{{Alias: "legacy", CapabilityId: "tool"}, {Alias: "hidden", CapabilityId: "tool", Revision: "r1"}},
	}})
	mustWork(t, err)
	visible, err := g.ListTools(userCtx, &gatewayv1.ListToolsRequest{Namespace: main.Namespace, VirtualServerId: "tools"})
	mustWork(t, err)
	if got := visible.GetTools(); len(got) != 1 || got[0].GetAlias() != "legacy" || got[0].GetRevision() != "" {
		t.Fatalf("caller should see only the granted legacy alias: %v", visible)
	}

	upstream := func(revision, tool string) *gatewayv1.ManagedMcpTarget {
		return &gatewayv1.ManagedMcpTarget{CapabilityId: "tool", Revision: revision,
			Target: &gatewayv1.ManagedMcpTarget_McpUpstream{McpUpstream: &gatewayv1.McpUpstreamTarget{UpstreamId: "peer", Tool: tool}}}
	}
	command := &gatewayv1.ManagedMcpTarget{CapabilityId: "offline", Revision: "public-1",
		Target: &gatewayv1.ManagedMcpTarget_Command{Command: &gatewayv1.CommandTarget{Id: "command", Revision: "unregistered"}}}
	for _, scope := range []struct {
		ctx       context.Context
		namespace string
		want      []*gatewayv1.ManagedMcpTarget
	}{
		{mainCtx, main.Namespace, []*gatewayv1.ManagedMcpTarget{command, upstream("", "main.tool"), upstream("r1", "main.r1"), upstream("r2", "main.r2")}},
		{sharedCtx, shared.Namespace, []*gatewayv1.ManagedMcpTarget{upstream("", "shared.tool")}},
	} {
		got, err := g.ListManagedMcpTargets(scope.ctx, &gatewayv1.ListManagedMcpTargetsRequest{Namespace: scope.namespace})
		mustWork(t, err)
		if !proto.Equal(got, &gatewayv1.ListManagedMcpTargetsResponse{Targets: scope.want}) {
			t.Fatalf("%s configured targets: got %v, want %v", scope.namespace, got.GetTargets(), scope.want)
		}
	}
	if _, err := g.ListManagedMcpTargets(userCtx, &gatewayv1.ListManagedMcpTargetsRequest{Namespace: main.Namespace}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("invoker could inspect managed targets: %v", err)
	}
	if _, err := g.ListManagedMcpTargets(mainCtx, &gatewayv1.ListManagedMcpTargetsRequest{Namespace: shared.Namespace}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("admitted non-operator could inspect shared namespace targets: %v", err)
	}

	t.Run("upstream_uses", func(t *testing.T) {
		_, err := g.CreateVirtualServer(mainCtx, &gatewayv1.CreateVirtualServerRequest{Namespace: main.Namespace, VirtualServer: &gatewayv1.VirtualServer{
			Id: "mirror", Tools: []*gatewayv1.ToolBinding{{Alias: "legacy", CapabilityId: "tool"}},
		}})
		mustWork(t, err)
		_, err = g.PutUpstream(mainCtx, &gatewayv1.PutUpstreamRequest{Namespace: main.Namespace, Upstream: &gatewayv1.Upstream{
			Id: "unused", Endpoint: peer.URL, Protocol: gatewayv1.Protocol_PROTOCOL_MCP,
		}})
		mustWork(t, err)

		req := &gatewayv1.ListManagedMcpUpstreamUsesRequest{Namespace: main.Namespace, UpstreamId: "peer", PageSize: 1}
		var firstToken string
		want := []*gatewayv1.ManagedMcpUpstreamUse{
			{CapabilityId: "tool", UpstreamTool: "main.tool", PublicationId: "mirror", Alias: "legacy"},
			{CapabilityId: "tool", UpstreamTool: "main.tool", PublicationId: "tools", Alias: "legacy"},
			{CapabilityId: "tool", Revision: "r1", UpstreamTool: "main.r1", PublicationId: "tools", Alias: "hidden"},
			{CapabilityId: "tool", Revision: "r2", UpstreamTool: "main.r2"},
		}
		for i, use := range want {
			page, err := g.ListManagedMcpUpstreamUses(mainCtx, req)
			mustWork(t, err)
			if uses := page.GetUses(); len(uses) != 1 || !proto.Equal(uses[0], use) ||
				page.GetUnused() || (page.GetNextPageToken() != "") != (i+1 < len(want)) {
				t.Fatalf("page %d: got %v, want %v", i+1, page, use)
			}
			req.PageToken = page.GetNextPageToken()
			if i == 0 {
				firstToken = req.PageToken
			}
		}

		sharedPage, err := g.ListManagedMcpUpstreamUses(sharedCtx, &gatewayv1.ListManagedMcpUpstreamUsesRequest{Namespace: shared.Namespace, UpstreamId: "peer"})
		mustWork(t, err)
		if !proto.Equal(sharedPage, &gatewayv1.ListManagedMcpUpstreamUsesResponse{Uses: []*gatewayv1.ManagedMcpUpstreamUse{{CapabilityId: "tool", UpstreamTool: "shared.tool"}}}) {
			t.Fatalf("other namespace did not retain its own exact upstream uses: %v", sharedPage)
		}
		empty, err := g.ListManagedMcpUpstreamUses(mainCtx, &gatewayv1.ListManagedMcpUpstreamUsesRequest{Namespace: main.Namespace, UpstreamId: "unused"})
		mustWork(t, err)
		if !proto.Equal(empty, &gatewayv1.ListManagedMcpUpstreamUsesResponse{Unused: true}) {
			t.Fatalf("registered unused upstream: %v", empty)
		}

		for _, tc := range []struct {
			name, namespace, upstream, token string
			ctx                              context.Context
			size                             int32
			want                             codes.Code
		}{
			{name: "missing", namespace: main.Namespace, upstream: "missing", ctx: mainCtx, want: codes.NotFound},
			{name: "wrong protocol", namespace: main.Namespace, upstream: "agent", ctx: mainCtx, want: codes.NotFound},
			{name: "outside namespace", namespace: main.Namespace, upstream: "peer", ctx: sharedCtx, want: codes.PermissionDenied},
			{name: "membership only", namespace: shared.Namespace, upstream: "peer", ctx: mainCtx, want: codes.PermissionDenied},
			{name: "invocation grant only", namespace: main.Namespace, upstream: "peer", ctx: userCtx, want: codes.PermissionDenied},
			{name: "deny before validation", namespace: main.Namespace, upstream: "malformed/id", ctx: userCtx, size: -1, want: codes.PermissionDenied},
			{name: "invalid page cap", namespace: main.Namespace, upstream: "peer", ctx: mainCtx, size: 101, want: codes.InvalidArgument},
			{name: "cursor across namespaces", namespace: shared.Namespace, upstream: "peer", token: firstToken, ctx: sharedCtx, want: codes.InvalidArgument},
			{name: "unauthenticated", namespace: main.Namespace, upstream: "peer", ctx: t.Context(), want: codes.Unauthenticated},
		} {
			got, err := g.ListManagedMcpUpstreamUses(tc.ctx, &gatewayv1.ListManagedMcpUpstreamUsesRequest{
				Namespace: tc.namespace, UpstreamId: tc.upstream, PageSize: tc.size, PageToken: tc.token,
			})
			if status.Code(err) != tc.want || got != nil {
				t.Errorf("%s: want %v and no response, got %v (%v)", tc.name, tc.want, got, err)
			}
		}
		if got := upstreamRequests.Load(); got != 0 {
			t.Errorf("registry reads reached the upstream %d times", got)
		}
	})
}

func gatewayRegistryClient(t *testing.T, membership map[string]identity.Membership, callers ...auth.Credential) gatewayv1.GatewayServiceClient {
	t.Helper()
	store, err := gatewaystorage.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	transport := directhttp.NewTransport()
	t.Cleanup(transport.CloseIdleConnections)
	server, policy := configuredWireServer(t, callers, membership)
	service := gateway.NewService(store, func(_ context.Context, actor identity.Actor) bool { return policy.IsOperator(actor) })
	gatewayv1.RegisterGatewayServiceServer(server, grpctransport.NewGatewayServer(service, gateway.NewCommandRouter(0, false), mcphttp.NewAdapter(transport), nil))
	conn, _ := connectWireServer(t, server, insecure.NewCredentials())
	return gatewayv1.NewGatewayServiceClient(conn)
}
