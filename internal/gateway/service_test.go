package gateway_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestRegistryReopenNamespaceIsolationAndRevocation(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "registry #%.sqlite")
	store, service := openRegistry(t, path)
	operatorA := principal("alpha", "registry", identity.Workload)
	operatorB := principal("beta", "registry", identity.Workload)
	alice := principal("alpha", "alice", identity.User)
	aliceOtherNamespace := principal("beta", "alice", identity.User)
	aliceWorkload := principal("alpha", "alice", identity.Workload)
	grant := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "tool.echo"}
	capability := gateway.Capability{ID: "echo", Protocol: gateway.MCP, UpstreamID: "shared-id", UpstreamTool: "upstream.echo", Permission: grant.Permission, Description: "Echo text"}
	virtual := gateway.VirtualServer{ID: "namespace-tools", Tools: []gateway.ToolBinding{{Alias: "stable.echo", CapabilityID: capability.ID}}}

	for _, entry := range []struct {
		operator identity.Actor
		endpoint string
	}{{operatorA, "https://alpha.example/mcp"}, {operatorB, "https://beta.example/mcp"}} {
		must(t, service.PutUpstream(ctx, entry.operator, gateway.Upstream{ID: capability.UpstreamID, Protocol: gateway.MCP, Endpoint: entry.endpoint}))
		must(t, service.PutCapability(ctx, entry.operator, capability))
		must(t, service.PutVirtualServer(ctx, entry.operator, virtual))
	}
	must(t, service.SetGrant(ctx, operatorA, grant, true))
	must(t, service.PutCapability(ctx, operatorA, gateway.Capability{
		ID: "secret", Protocol: gateway.MCP, UpstreamID: capability.UpstreamID, UpstreamTool: "secret", Permission: "tool.secret",
	}))
	must(t, service.PutUpstream(ctx, operatorA, gateway.Upstream{ID: "agent-rpc", Protocol: gateway.A2A, Endpoint: "https://alpha.example/a2a"}))
	must(t, service.PutCapability(ctx, operatorA, gateway.Capability{ID: "agent", Protocol: gateway.A2A, UpstreamID: "agent-rpc", Permission: "agent.send"}))
	must(t, service.SetGrant(ctx, operatorA, gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "agent.send"}, true))
	must(t, store.Close())

	_, service = openRegistry(t, path)
	capabilities, err := service.ListCapabilities(ctx, alice)
	must(t, err)
	if len(capabilities) != 2 || capabilities[0].ID != "agent" || capabilities[1] != capability {
		t.Fatalf("discovered capabilities: %+v", capabilities)
	}
	servers, err := service.ListVirtualServers(ctx, alice)
	must(t, err)
	if !reflect.DeepEqual(servers, []string{virtual.ID}) {
		t.Fatalf("discovered virtual servers: %v", servers)
	}
	upstreams, err := service.ListUpstreams(ctx, operatorA)
	must(t, err)
	if len(upstreams) != 2 || upstreams[1].Endpoint != "https://alpha.example/mcp" {
		t.Fatalf("operator discovered upstreams: %+v", upstreams)
	}
	_, err = service.ListUpstreams(ctx, alice)
	wantError(t, err, gateway.ErrForbidden)

	wantRoute := gateway.ToolRoute{Endpoint: "https://alpha.example/mcp", Alias: "stable.echo", CapabilityID: "echo", UpstreamTool: "upstream.echo", Description: capability.Description}
	tools, err := service.ListTools(ctx, alice, virtual.ID)
	must(t, err)
	if !reflect.DeepEqual(tools, []gateway.ToolRoute{wantRoute}) {
		t.Fatalf("list discovered unexpected tools: %+v", tools)
	}
	route, err := service.ResolveTool(ctx, alice, virtual.ID, "stable.echo")
	must(t, err)
	if route != wantRoute {
		t.Fatalf("direct resolved route: %+v", route)
	}
	for _, unauthorized := range []identity.Actor{aliceOtherNamespace, aliceWorkload, operatorA} {
		_, err = service.ResolveTool(ctx, unauthorized, virtual.ID, "stable.echo")
		wantError(t, err, gateway.ErrNotFound)
	}
	_, err = service.ResolveTool(ctx, alice, virtual.ID, "upstream.echo")
	wantError(t, err, gateway.ErrNotFound)
	target, err := service.ResolveA2A(ctx, alice, "agent")
	must(t, err)
	if target.Endpoint != "https://alpha.example/a2a" {
		t.Fatalf("resolved A2A endpoint = %q", target.Endpoint)
	}
	_, err = service.ResolveA2A(ctx, alice, capability.ID)
	wantError(t, err, gateway.ErrNotFound)
	_, err = service.ResolveA2A(ctx, aliceOtherNamespace, "agent")
	wantError(t, err, gateway.ErrNotFound)

	must(t, service.SetGrant(ctx, operatorB, grant, true))
	route, err = service.ResolveTool(ctx, aliceOtherNamespace, virtual.ID, "stable.echo")
	must(t, err)
	if route.Endpoint != "https://beta.example/mcp" {
		t.Fatalf("same alias crossed namespaces: %+v", route)
	}
	_, admin := openRegistry(t, path)
	must(t, admin.SetGrant(ctx, operatorA, grant, false))
	_, err = service.ResolveTool(ctx, alice, virtual.ID, "stable.echo")
	wantError(t, err, gateway.ErrNotFound)
	tools, err = service.ListTools(ctx, alice, virtual.ID)
	must(t, err)
	if len(tools) != 0 {
		t.Fatalf("revoked tool still listed: %+v", tools)
	}
}

func TestRegistryRejectsBadDestinationsAndRollsBackReplacement(t *testing.T) {
	ctx := t.Context()
	_, service := openRegistry(t, filepath.Join(t.TempDir(), "registry.sqlite"))
	operator := principal("namespace", "registry", identity.Workload)
	actor := principal("namespace", "alice", identity.User)
	for _, raw := range []string{
		"//example.test/rpc", "file:///etc/config", "http:///rpc", "http://user:pass@example.test/rpc",
		"https://example.test:65536/rpc", "http://example.test:0/", "https://example.test:/rpc",
		"https://example.test/a?", "https://example.test/a?token=credential", "https://example.test/#",
		"https://example.test/a b", "https://example.test/a\\b", "https://-site.test/a", "http://[not-ipv6]/rpc",
	} {
		err := service.PutUpstream(ctx, operator, gateway.Upstream{ID: "upstream", Protocol: gateway.MCP, Endpoint: raw})
		if !errors.Is(err, gateway.ErrInvalid) {
			t.Errorf("PutUpstream(%q) = %v; want ErrInvalid", raw, err)
		}
	}
	upstream := gateway.Upstream{ID: "upstream", Protocol: gateway.MCP, Endpoint: "http://[::1]:12345/mcp"}
	wantError(t, service.PutUpstream(ctx, actor, upstream), gateway.ErrForbidden)
	wantError(t, service.PutUpstream(ctx, principal("namespace", "registry", identity.User), upstream), gateway.ErrForbidden)
	wantError(t, service.PutUpstream(ctx, identity.Actor{}, upstream), gateway.ErrUnauthenticated)
	must(t, service.PutUpstream(ctx, operator, upstream))
	wantError(t, service.PutUpstream(ctx, operator, gateway.Upstream{ID: "../upstream", Protocol: gateway.MCP, Endpoint: upstream.Endpoint}), gateway.ErrInvalid)
	wantError(t, service.PutUpstream(ctx, operator, gateway.Upstream{ID: upstream.ID, Protocol: gateway.A2A, Endpoint: upstream.Endpoint}), gateway.ErrConflict)
	wantError(t, service.PutCapability(ctx, operator, gateway.Capability{ID: "wrong-protocol", UpstreamID: upstream.ID, Protocol: gateway.A2A, Permission: "agent.send"}), gateway.ErrNotFound)
	wantError(t, service.PutCapability(ctx, operator, gateway.Capability{ID: "missing", UpstreamID: "unknown", Protocol: gateway.MCP, UpstreamTool: "x", Permission: "tool.use"}), gateway.ErrNotFound)

	capability := gateway.Capability{ID: "configured", UpstreamID: upstream.ID, Protocol: gateway.MCP, UpstreamTool: "real", Permission: "tool.use"}
	must(t, service.PutCapability(ctx, operator, capability))
	capability.UpstreamTool = "different"
	wantError(t, service.PutCapability(ctx, operator, capability), gateway.ErrConflict)
	grant := gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: "tool.use"}
	wantError(t, service.SetGrant(ctx, actor, grant, true), gateway.ErrForbidden)
	must(t, service.SetGrant(ctx, operator, grant, true))
	virtual := gateway.VirtualServer{ID: "virtual", Tools: []gateway.ToolBinding{{Alias: "stable", CapabilityID: capability.ID}}}
	must(t, service.PutVirtualServer(ctx, operator, virtual))
	wantError(t, service.PutVirtualServer(ctx, operator, gateway.VirtualServer{ID: virtual.ID, Tools: []gateway.ToolBinding{
		{Alias: "would-have-been-inserted", CapabilityID: capability.ID}, {Alias: "broken", CapabilityID: "not-configured"},
	}}), gateway.ErrNotFound)
	wantError(t, service.PutVirtualServer(ctx, operator, gateway.VirtualServer{ID: virtual.ID, Tools: []gateway.ToolBinding{
		{Alias: "dup", CapabilityID: capability.ID}, {Alias: "dup", CapabilityID: capability.ID},
	}}), gateway.ErrInvalid)
	route, err := service.ResolveTool(ctx, actor, virtual.ID, "stable")
	must(t, err)
	if route.UpstreamTool != "real" {
		t.Fatalf("failed replacement changed original route: %+v", route)
	}
	_, err = service.ResolveTool(ctx, actor, virtual.ID, "would-have-been-inserted")
	wantError(t, err, gateway.ErrNotFound)
	_, err = service.ListTools(ctx, actor, "not-configured")
	wantError(t, err, gateway.ErrNotFound)
	_, err = service.ResolveTool(ctx, actor, virtual.ID, "../malformed")
	wantError(t, err, gateway.ErrInvalid)
}

func TestRegisterSelfContainedSchemas(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "field.json")
	must(t, os.WriteFile(file, []byte(`{"type":"string"}`), 0o600))
	ref := (&url.URL{Scheme: "file", Path: "/" + strings.TrimLeft(filepath.ToSlash(file), "/")}).String()
	external := fmt.Sprintf(`{"type":"object","properties":{"name":{"$ref":%q}}}`, ref)
	const local = `{"type":"object","properties":{"name":{"$ref":"#/$defs/name"}},"$defs":{"name":{"type":"string"}}}`
	_, svc := openRegistry(t, filepath.Join(dir, "registry.sqlite"))
	operator := principal("namespace", "registry", identity.Workload)
	c := gateway.Capability{ID: "lookup", Revision: "v1", Permission: "read", Command: &gateway.CommandTarget{ID: "lookup", Revision: "build-123"}}
	c.InputSchema, c.OutputSchema = external, local
	wantError(t, svc.PutCapability(t.Context(), operator, c), gateway.ErrInvalid)
	c.InputSchema, c.OutputSchema = local, external
	wantError(t, svc.PutCapability(t.Context(), operator, c), gateway.ErrInvalid)
	c.InputSchema, c.OutputSchema = local, local
	must(t, svc.PutCapability(t.Context(), operator, c))
}

func openRegistry(t *testing.T, path string) (*storage.SQLiteStore, *gateway.Service) {
	t.Helper()
	store, err := storage.OpenSQLite(t.Context(), path)
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	return store, gateway.NewService(store, func(_ context.Context, p identity.Actor) bool {
		return p.Kind == identity.Workload && p.SubjectID == "registry"
	})
}

func principal(namespace, subject string, kind identity.Kind) identity.Actor {
	return identity.Actor{Namespace: namespace, Principal: identity.Principal{SubjectID: subject, Kind: kind}}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v; want %v", err, want)
	}
}
