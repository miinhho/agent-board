package storage

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

func TestLegacyGatewaySchemaRefusedWithoutWrites(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "registry.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `
CREATE TABLE gateway_upstreams (
    tenant TEXT NOT NULL, id TEXT NOT NULL, protocol TEXT NOT NULL, endpoint TEXT NOT NULL,
    PRIMARY KEY (tenant, id)
);
INSERT INTO gateway_upstreams VALUES ('t','peer','mcp','https://example.test');`)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(ctx, path)
	if store != nil {
		_ = store.Close()
	}
	if !errors.Is(err, schemainit.ErrIncompatible) {
		t.Fatalf("opening legacy store: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("opening the legacy database modified its contents")
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != filepath.Base(path) {
		t.Fatalf("unexpected files after refusing legacy database: %v", entries)
	}
}

func TestNamespaceRevisionsReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "registry.db")
	store, err := OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	actor := identity.Actor{Namespace: "t", Principal: identity.Principal{SubjectID: "caller", Kind: identity.User}}
	other := actor
	other.Namespace = "other"
	op := func(_ context.Context, p identity.Actor) bool { return p == actor || p == other }
	svc := gateway.NewService(store, op)
	target := gateway.CommandTarget{ID: "formatter", Revision: "build-6"}
	v := gateway.Capability{ID: "format", Revision: "public-1", InputSchema: `{"type":"object"}`, OutputSchema: `{"type":"object","required":["value"]}`, Permission: "use", Command: &target}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { must(store.Close()) })
	grant := gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: "use"}
	must(svc.SetGrant(ctx, actor, grant, true))
	unversioned := gateway.Capability{ID: "format", Permission: "use", Command: &gateway.CommandTarget{ID: "formatter", Revision: "build-5"}}
	must(svc.PutCapability(ctx, actor, unversioned))
	must(svc.PutUpstream(ctx, actor, gateway.Upstream{ID: "peer", Protocol: gateway.MCP, Endpoint: "https://example.test"}))
	must(svc.PutCapability(ctx, actor, gateway.Capability{ID: "echo", UpstreamID: "peer", Protocol: gateway.MCP, UpstreamTool: "up.echo", Permission: "use"}))
	must(svc.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: "tools", Tools: []gateway.ToolBinding{{Alias: "say", CapabilityID: "echo"}, {Alias: "fmt", CapabilityID: "format"}}}))
	must(svc.PutCapability(ctx, actor, v))
	must(svc.PutCapability(ctx, actor, v))
	modified := v
	modified.OutputSchema = `{"type":"object"}`
	if err := svc.PutCapability(ctx, actor, modified); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("mutated contract: %v", err)
	}
	modified = v
	modified.Command = &gateway.CommandTarget{ID: target.ID, Revision: "build-7"}
	if err := svc.PutCapability(ctx, actor, modified); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("rebound public revision: %v", err)
	}
	modified.Revision = "public-2"
	must(svc.PutCapability(ctx, actor, modified))
	must(svc.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: "published", Tools: []gateway.ToolBinding{{Alias: "fmt", CapabilityID: v.ID, Revision: v.Revision}}}))
	otherTarget := gateway.CommandTarget{ID: target.ID, Revision: "other-build"}
	otherRevision := v
	otherRevision.Command = &otherTarget
	must(svc.PutCapability(ctx, other, otherRevision))
	must(svc.PutVirtualServer(ctx, other, gateway.VirtualServer{ID: "published", Tools: []gateway.ToolBinding{{Alias: "fmt", CapabilityID: v.ID, Revision: v.Revision}}}))
	if _, err := svc.ResolveTool(ctx, other, "published", "fmt"); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("grant applied across namespaces: %v", err)
	}
	must(svc.SetGrant(ctx, other, grant, true))
	must(store.Close())
	store, err = OpenSQLite(ctx, path)
	must(err)
	svc = gateway.NewService(store, op)
	for _, expect := range []gateway.Capability{v, modified} {
		route, err := store.ResolveRevision(ctx, actor, expect.ID, expect.Revision)
		must(err)
		if route.Command == nil || route.CommandBinding() != (gateway.CommandBinding{CapabilityID: expect.ID, CapabilityRevision: expect.Revision, Target: *expect.Command}) || route.InputSchema != expect.InputSchema || route.OutputSchema != expect.OutputSchema {
			t.Fatalf("incorrect reopened binding %+v", route)
		}
	}
	if _, err := store.ResolveRevision(ctx, actor, v.ID, target.Revision); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("backend revision used as public identity: %v", err)
	}
	route, err := svc.ResolveTool(ctx, actor, "published", "fmt")
	must(err)
	if route.Revision != v.Revision || route.Command == nil || *route.Command != target {
		t.Fatalf("reopened alias moved: %+v", route)
	}
	route, err = svc.ResolveTool(ctx, other, "published", "fmt")
	must(err)
	if route.Revision != v.Revision || route.Command == nil || *route.Command != otherTarget {
		t.Fatalf("reopened alias crossed namespaces: %+v", route)
	}
	unversionedRoute, err := svc.ResolveTool(ctx, actor, "tools", "fmt")
	must(err)
	if unversionedRoute.Revision != "" || unversionedRoute.Command == nil || *unversionedRoute.Command != *unversioned.Command {
		t.Fatalf("unversioned alias moved: %+v", unversionedRoute)
	}
	oldPeer, err := svc.ResolveTool(ctx, actor, "tools", "say")
	must(err)
	if oldPeer.Endpoint != "https://example.test" || oldPeer.UpstreamTool != "up.echo" {
		t.Fatalf("lost legacy upstream: %+v", oldPeer)
	}
}

func TestSQLiteUpstreamUsesReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "gateway.sqlite")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *SQLiteStore {
		t.Helper()
		store, err := OpenSQLite(ctx, path)
		must(err)
		t.Cleanup(func() { must(store.Close()) })
		return store
	}
	store := open()
	actor := identity.Actor{Namespace: "work", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	service := gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == actor })
	must(service.PutUpstream(ctx, actor, gateway.Upstream{ID: "peer", Protocol: gateway.MCP, Endpoint: "https://example.test"}))
	must(service.PutCapability(ctx, actor, gateway.Capability{ID: "echo", Protocol: gateway.MCP, UpstreamID: "peer", UpstreamTool: "echo", Permission: "echo"}))
	must(service.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: "pub", Tools: []gateway.ToolBinding{
		{CapabilityID: "echo", Alias: "first"}, {CapabilityID: "echo", Alias: "second"},
	}}))
	// Simulate the previously supported SQLite format with live records but no
	// persisted inverse index. Its metadata marker and relationships are unchanged.
	_, err := store.db.ExecContext(ctx, `DROP INDEX gateway_published_revision`)
	must(err)
	before, err := service.ListManagedMcpUpstreamUses(ctx, actor, "peer", 1, "")
	must(err)
	if len(before.Uses) != 1 || before.Uses[0].Alias != "first" || before.NextPageToken == "" {
		t.Fatalf("first alias before the upgrade: %+v", before)
	}
	must(store.Close())

	store = open()
	var installed bool
	must(store.db.QueryRowContext(ctx, `
SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type='index' AND name='gateway_published_revision')`).Scan(&installed))
	if !installed {
		t.Fatal("publication index was not installed on the reopened database")
	}
	service = gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == actor })
	after, err := service.ListManagedMcpUpstreamUses(ctx, actor, "peer", 1, before.NextPageToken)
	must(err)
	want := gateway.ManagedMcpUpstreamUse{CapabilityID: "echo", UpstreamTool: "echo", PublicationID: "pub", Alias: "second"}
	if len(after.Uses) != 1 || after.Uses[0] != want || after.NextPageToken != "" || after.Unused {
		t.Fatalf("cursor lost the saved alias after upgrade: %+v", after)
	}

	_, err = store.db.ExecContext(ctx, `
DROP INDEX gateway_published_revision;
CREATE INDEX gateway_published_revision ON gateway_publications(namespace, capability_id COLLATE NOCASE, public_revision);`)
	must(err)
	must(store.Close())
	invalid, err := OpenSQLite(ctx, path)
	if invalid != nil {
		_ = invalid.Close()
	}
	if !errors.Is(err, schemainit.ErrIncompatible) {
		t.Fatalf("opening a registry with the wrong index definition: %v", err)
	}
}
