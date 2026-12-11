package gateway_test

import (
	"context"
	"path/filepath"
	"slices"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestManagedPublicationCompareAndReplace(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			var stores [2]gateway.Store
			if backend == "sqlite" {
				path := filepath.Join(t.TempDir(), "gateway.sqlite")
				for i := range stores {
					store, err := storage.OpenSQLite(ctx, path)
					must(t, err)
					t.Cleanup(func() { must(t, store.Close()) })
					stores[i] = store
				}
			} else {
				pair := openPair(t, backend, dbtest.DSN(t, backend))
				stores[0], stores[1] = pair[0], pair[1]
			}
			op := principal("work", "operator", identity.User)
			s := [2]*gateway.Service{
				gateway.NewService(stores[0], func(_ context.Context, a identity.Actor) bool { return a == op }),
				gateway.NewService(stores[1], func(_ context.Context, a identity.Actor) bool { return a == op }),
			}
			must(t, s[0].PutUpstream(ctx, op, gateway.Upstream{ID: "peer", Protocol: gateway.MCP, Endpoint: "https://example.test/mcp"}))
			for _, id := range []string{"visible", "hidden"} {
				must(t, s[0].PutCapability(ctx, op, gateway.Capability{
					ID: id, Revision: "r1", InputSchema: `{"type":"object"}`, OutputSchema: `{"type":"object"}`, Protocol: gateway.MCP,
					UpstreamID: "peer", UpstreamTool: id, Permission: id,
				}))
			}
			must(t, s[0].PutCapability(ctx, op, gateway.Capability{
				ID: "hidden", Permission: "hidden", Command: &gateway.CommandTarget{ID: "formatter", Revision: "build-5"},
			}))
			targets, err := s[1].ListManagedMcpTargets(ctx, op)
			must(t, err)
			if len(targets) != 3 ||
				targets[0].CapabilityID != "hidden" || targets[0].Revision != "" || targets[0].Command == nil ||
				*targets[0].Command != (gateway.CommandTarget{ID: "formatter", Revision: "build-5"}) ||
				targets[1] != (gateway.ManagedMcpTarget{CapabilityID: "hidden", Revision: "r1", UpstreamID: "peer", UpstreamTool: "hidden"}) ||
				targets[2] != (gateway.ManagedMcpTarget{CapabilityID: "visible", Revision: "r1", UpstreamID: "peer", UpstreamTool: "visible"}) {
				t.Fatalf("incorrect configured targets before any publication or grants: %+v", targets)
			}
			const id = "publication"
			must(t, s[0].CreateVirtualServer(ctx, op, gateway.VirtualServer{ID: id}))
			wantError(t, s[1].CreateVirtualServer(ctx, op, gateway.VirtualServer{ID: id}), gateway.ErrConflict)
			empty, err := s[1].GetManagedVirtualServer(ctx, op, id)
			must(t, err)
			if empty.ContentTag == "" || len(empty.Server.Tools) != 0 {
				t.Fatalf("empty publication lost its identity: %+v", empty)
			}
			base := []gateway.ToolBinding{{Alias: "a", CapabilityID: "visible", Revision: "r1"}, {Alias: "z", CapabilityID: "hidden", Revision: "r1"}}
			must(t, s[0].ReplaceVirtualServer(ctx, op, gateway.VirtualServer{ID: id, Tools: base}, empty.ContentTag))
			prior, err := s[0].GetManagedVirtualServer(ctx, op, id)
			must(t, err)
			if !slices.Equal(prior.Server.Tools, base) || prior.ContentTag == empty.ContentTag {
				t.Fatalf("operator read did not include the complete publication: %+v", prior)
			}
			edits := [2]gateway.VirtualServer{{ID: id, Tools: base[:1]}, {ID: id, Tools: base[1:]}}
			errPair := concurrently(func(i int) error { return s[i].ReplaceVirtualServer(ctx, op, edits[i], prior.ContentTag) })
			winner := 0
			if errPair[0] != nil {
				winner = 1
			}
			must(t, errPair[winner])
			wantError(t, errPair[1-winner], gateway.ErrStalePublication)
			observed, err := s[1].GetManagedVirtualServer(ctx, op, id)
			must(t, err)
			if !slices.Equal(observed.Server.Tools, edits[winner].Tools) {
				t.Fatalf("publication is not the complete winning replacement: %+v", observed)
			}
			broken := gateway.VirtualServer{ID: id, Tools: []gateway.ToolBinding{{Alias: "bad", CapabilityID: "missing", Revision: "r1"}}}
			wantError(t, s[1].ReplaceVirtualServer(ctx, op, broken, observed.ContentTag), gateway.ErrNotFound)
			after, err := s[0].GetManagedVirtualServer(ctx, op, id)
			must(t, err)
			if after.ContentTag != observed.ContentTag || !slices.Equal(after.Server.Tools, observed.Server.Tools) {
				t.Fatalf("failed replacement lost publication: %+v", after)
			}
			must(t, s[0].PutVirtualServer(ctx, op, gateway.VirtualServer{ID: id, Tools: base}))
			wantError(t, s[1].ReplaceVirtualServer(ctx, op, edits[1-winner], observed.ContentTag), gateway.ErrStalePublication)
		})
	}
}
