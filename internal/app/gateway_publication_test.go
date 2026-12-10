package app

import (
	"slices"
	"strings"
	"testing"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
