package app

import (
	"context"
	"slices"
	"strings"
	"testing"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestGatewayManagedPublicationRequiresOperator(t *testing.T) {
	op := identity.Actor{Namespace: "main", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	user := identity.Actor{Namespace: op.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "caller"}}
	opToken, userToken := strings.Repeat("a", 32), strings.Repeat("b", 32)
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{}},
		[]fixtureCredential{{opToken, op}, {userToken, user}}, op)
	member := op
	member.Namespace = "secondary"
	fixtureMember(&cfg, member)
	g := gatewayv1.NewGatewayServiceClient(testConnection(t, startRole(t, Gateway, cfg)))
	admin, caller := outgoingCredential(t.Context(), opToken), outgoingCredential(t.Context(), userToken)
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
	if _, err := g.ListGrants(admin, &gatewayv1.ListGrantsRequest{Namespace: member.Namespace}); status.Code(err) != codes.PermissionDenied {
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
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{}},
		[]fixtureCredential{{mainToken, main}, {sharedToken, shared}, {userToken, user}}, main, shared)
	fixtureMember(&cfg, identity.Actor{Namespace: shared.Namespace, Principal: main.Principal})
	g := gatewayv1.NewGatewayServiceClient(testConnection(t, startRole(t, Gateway, cfg)))
	mainCtx := outgoingCredential(t.Context(), mainToken)
	sharedCtx := outgoingCredential(t.Context(), sharedToken)
	userCtx := outgoingCredential(t.Context(), userToken)

	for _, scope := range []struct {
		ctx       context.Context
		namespace string
		tool      string
	}{{mainCtx, main.Namespace, "main.tool"}, {sharedCtx, shared.Namespace, "shared.tool"}} {
		_, err := g.PutUpstream(scope.ctx, &gatewayv1.PutUpstreamRequest{Namespace: scope.namespace,
			Upstream: &gatewayv1.Upstream{Id: "peer", Endpoint: "https://example.test/mcp", Protocol: gatewayv1.Protocol_PROTOCOL_MCP}})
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
}
