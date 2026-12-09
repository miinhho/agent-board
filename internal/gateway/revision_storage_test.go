package gateway

import (
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestRevisionMigrationAndReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "registry.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, legacySchema+`
INSERT INTO gateway_upstreams VALUES ('t','peer','mcp','https://example.test');
INSERT INTO gateway_capabilities VALUES ('t','echo','peer','mcp','up.echo','use','');
INSERT INTO gateway_command_capabilities VALUES ('t','format','formatter','build-5','use','');
INSERT INTO gateway_grants VALUES ('t','user','caller','use');
INSERT INTO gateway_virtual_servers VALUES ('t','tools');
INSERT INTO gateway_tool_bindings VALUES ('t','tools','say','echo');
INSERT INTO gateway_command_bindings VALUES ('t','tools','fmt','format');`)
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	actor := identity.Actor{Namespace: "t", Principal: identity.Principal{SubjectID: "caller", Kind: identity.User}}
	op := func(p identity.Actor) bool { return p == actor }
	svc := NewService(store, op)
	target := CommandTarget{ID: "formatter", Revision: "build-6"}
	v := Capability{ID: "format", Revision: "public-1", InputSchema: `{"type":"object"}`, OutputSchema: `{"type":"object","required":["value"]}`, Permission: "use", Command: &target}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(svc.PutCapability(ctx, actor, v))
	must(svc.PutCapability(ctx, actor, v))
	modified := v
	modified.OutputSchema = `{"type":"object"}`
	if err := svc.PutCapability(ctx, actor, modified); !errors.Is(err, ErrConflict) {
		t.Fatalf("mutated contract: %v", err)
	}
	modified = v
	modified.Command = &CommandTarget{ID: target.ID, Revision: "build-7"}
	if err := svc.PutCapability(ctx, actor, modified); !errors.Is(err, ErrConflict) {
		t.Fatalf("rebound public revision: %v", err)
	}
	modified.Revision = "public-2"
	must(svc.PutCapability(ctx, actor, modified))
	must(svc.PutVirtualServer(ctx, actor, VirtualServer{ID: "published", Tools: []ToolBinding{{Alias: "fmt", CapabilityID: v.ID, Revision: v.Revision}}}))
	must(store.Close())
	store, err = OpenSQLite(ctx, path)
	must(err)
	t.Cleanup(func() { must(store.Close()) })
	svc = NewService(store, op)
	for _, expect := range []Capability{v, modified} {
		route, err := store.ResolveRevision(ctx, actor, expect.ID, expect.Revision)
		must(err)
		if route.Command == nil || route.CommandBinding() != (CommandBinding{CapabilityID: expect.ID, CapabilityRevision: expect.Revision, Target: *expect.Command}) || route.InputSchema != expect.InputSchema || route.OutputSchema != expect.OutputSchema {
			t.Fatalf("incorrect reopened binding %+v", route)
		}
	}
	if _, err := store.ResolveRevision(ctx, actor, v.ID, target.Revision); !errors.Is(err, ErrNotFound) {
		t.Fatalf("backend revision used as public identity: %v", err)
	}
	route, err := svc.ResolveTool(ctx, actor, "published", "fmt")
	must(err)
	if route.Revision != v.Revision || route.Command == nil || *route.Command != target {
		t.Fatalf("reopened alias moved: %+v", route)
	}
	legacy, err := svc.ResolveTool(ctx, actor, "tools", "fmt")
	must(err)
	if legacy.Revision != "" || legacy.Command == nil || legacy.Command.Revision != "build-5" {
		t.Fatalf("legacy alias moved: %+v", legacy)
	}
	oldPeer, err := svc.ResolveTool(ctx, actor, "tools", "say")
	must(err)
	if oldPeer.Endpoint != "https://example.test" || oldPeer.UpstreamTool != "up.echo" {
		t.Fatalf("lost legacy upstream: %+v", oldPeer)
	}
}
