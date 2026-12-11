package gateway_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

func TestManagedMcpUpstreamUses(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			var path, dsn string
			if backend == "sqlite" {
				path = filepath.Join(t.TempDir(), "gateway.sqlite")
			} else {
				dsn = dbtest.DSN(t, backend)
			}
			open := func() interface {
				gateway.Store
				Close() error
			} {
				if backend == "sqlite" {
					s, err := storage.OpenSQLite(ctx, path)
					must(t, err)
					t.Cleanup(func() { must(t, s.Close()) })
					return s
				}
				s, err := storage.OpenServerStore(ctx, backend, dsn)
				must(t, err)
				t.Cleanup(func() { must(t, s.Close()) })
				return s
			}
			store := open()

			op := principal("work", "operator", identity.User)
			otherOp := principal("other", "operator", identity.User)
			caller := principal("work", "consumer", identity.User)
			isOperator := func(_ context.Context, a identity.Actor) bool { return a == op || a == otherOp }
			svc := gateway.NewService(store, isOperator)
			upstream := func(actor identity.Actor, id string, protocol gateway.Protocol) {
				must(t, svc.PutUpstream(ctx, actor, gateway.Upstream{ID: id, Protocol: protocol, Endpoint: "https://example.test/endpoint"}))
			}
			for _, id := range []string{"Peer", "peer", "unused"} {
				upstream(op, id, gateway.MCP)
			}
			upstream(op, "agent", gateway.A2A)
			upstream(otherOp, "Peer", gateway.MCP)
			upstream(otherOp, "remote-only", gateway.MCP)
			capability := func(actor identity.Actor, id, rev, peer, tool string) {
				c := gateway.Capability{ID: id, Revision: rev, Permission: "invoke-" + id, UpstreamID: peer, UpstreamTool: tool, Protocol: gateway.MCP}
				if rev != "" {
					c.InputSchema, c.OutputSchema = `{"type":"object"}`, `{"type":"object"}`
				}
				must(t, svc.PutCapability(ctx, actor, c))
			}
			capability(op, "echo", "", "Peer", "tool")
			capability(op, "echo", "R1", "Peer", "Tool")
			capability(op, "echo", "r1", "Peer", "tool")
			capability(op, "echo", "r2", "peer", "tool")
			capability(op, "only-config", "r1", "Peer", "other-tool")
			capability(op, "tail", "r1", "Peer", "tail-tool")
			capability(otherOp, "echo", "r1", "Peer", "other-namespace")
			must(t, svc.SetGrant(ctx, op, gateway.Grant{Kind: caller.Kind, SubjectID: caller.SubjectID, Permission: "invoke-echo"}, true))
			publish := func(actor identity.Actor, id string, bindings ...gateway.ToolBinding) {
				must(t, svc.PutVirtualServer(ctx, actor, gateway.VirtualServer{ID: id, Tools: bindings}))
			}
			upperAlias := gateway.ToolBinding{Alias: "Same", CapabilityID: "echo", Revision: "r1"}
			lowerAlias := gateway.ToolBinding{Alias: "same", CapabilityID: "echo", Revision: "r1"}
			firstTail := gateway.ToolBinding{Alias: "first", CapabilityID: "tail", Revision: "r1"}
			publish(op, "Legacy", gateway.ToolBinding{Alias: "legacy", CapabilityID: "echo"})
			publish(op, "Pub", upperAlias, lowerAlias)
			publish(op, "pub", lowerAlias, gateway.ToolBinding{Alias: "Same", CapabilityID: "echo", Revision: "R1"})
			publish(op, "trail", firstTail, gateway.ToolBinding{Alias: "last", CapabilityID: "tail", Revision: "r1"})
			publish(otherOp, "Pub", lowerAlias, gateway.ToolBinding{Alias: "leak", CapabilityID: "echo", Revision: "r1"})

			want := []gateway.ManagedMcpUpstreamUse{
				{CapabilityID: "echo", UpstreamTool: "tool", PublicationID: "Legacy", Alias: "legacy"},
				{CapabilityID: "echo", Revision: "R1", UpstreamTool: "Tool", PublicationID: "pub", Alias: "Same"},
				{CapabilityID: "echo", Revision: "r1", UpstreamTool: "tool", PublicationID: "Pub", Alias: "Same"},
				{CapabilityID: "echo", Revision: "r1", UpstreamTool: "tool", PublicationID: "Pub", Alias: "same"},
				{CapabilityID: "echo", Revision: "r1", UpstreamTool: "tool", PublicationID: "pub", Alias: "same"},
				{CapabilityID: "only-config", Revision: "r1", UpstreamTool: "other-tool"},
				{CapabilityID: "tail", Revision: "r1", UpstreamTool: "tail-tool", PublicationID: "trail", Alias: "first"},
				{CapabilityID: "tail", Revision: "r1", UpstreamTool: "tail-tool", PublicationID: "trail", Alias: "last"},
			}
			checkPage := func(page gateway.ManagedMcpUpstreamUsesPage, expected []gateway.ManagedMcpUpstreamUse, more, unused bool) {
				t.Helper()
				if !slices.Equal(page.Uses, expected) || (page.NextPageToken != "") != more || page.Unused != unused {
					t.Fatalf("page = %+v, want uses %+v, more=%v, unused=%v", page, expected, more, unused)
				}
			}
			var token, firstToken, beforeLast string
			for i, use := range want {
				page, err := svc.ListManagedMcpUpstreamUses(ctx, op, "Peer", 1, token)
				must(t, err)
				checkPage(page, []gateway.ManagedMcpUpstreamUse{use}, i+1 < len(want), false)
				token = page.NextPageToken
				if i == 0 {
					firstToken = token
					must(t, store.Close())
					store = open()
					svc = gateway.NewService(store, isOperator)
					if backend != "sqlite" {
						checkNativePublicationIndex(t, backend, dsn)
					}
				}
				if i == len(want)-2 {
					beforeLast = token
				}
			}
			page, err := svc.ListManagedMcpUpstreamUses(ctx, otherOp, "Peer", 100, "")
			must(t, err)
			checkPage(page, []gateway.ManagedMcpUpstreamUse{
				{CapabilityID: "echo", Revision: "r1", UpstreamTool: "other-namespace", PublicationID: "Pub", Alias: "leak"},
				{CapabilityID: "echo", Revision: "r1", UpstreamTool: "other-namespace", PublicationID: "Pub", Alias: "same"},
			}, false, false)

			page, err = svc.ListManagedMcpUpstreamUses(ctx, op, "unused", 0, "")
			must(t, err)
			checkPage(page, nil, false, true)
			for _, id := range []string{"remote-only", "agent"} {
				page, err = svc.ListManagedMcpUpstreamUses(ctx, op, id, 1, "")
				wantError(t, err, gateway.ErrNotFound)
				checkPage(page, nil, false, false)
			}
			for _, tc := range []struct {
				actor identity.Actor
				id    string
				size  int
				token string
				err   error
			}{
				{caller, "Peer", 1, "", gateway.ErrForbidden},
				{caller, "bad/id", -1, "invalid", gateway.ErrForbidden},
				{principal("other", "consumer", identity.User), "Peer", 1, "", gateway.ErrForbidden},
				{otherOp, "Peer", 1, firstToken, gateway.ErrInvalid},
				{op, "peer", 1, firstToken, gateway.ErrInvalid},
				{op, "Peer", 1, "invalid!", gateway.ErrInvalid},
				{op, "Peer", 1, firstToken + "\n", gateway.ErrInvalid},
				{op, "Peer", 101, "", gateway.ErrInvalid},
			} {
				page, err = svc.ListManagedMcpUpstreamUses(ctx, tc.actor, tc.id, tc.size, tc.token)
				wantError(t, err, tc.err)
				checkPage(page, nil, false, false)
			}

			publish(op, "trail", firstTail)
			page, err = svc.ListManagedMcpUpstreamUses(ctx, op, "Peer", 1, beforeLast)
			must(t, err)
			checkPage(page, nil, false, false)

			lowerAlias.Revision = "r2"
			oldPub, err := svc.GetManagedVirtualServer(ctx, op, "Pub")
			must(t, err)
			must(t, svc.ReplaceVirtualServer(ctx, op, gateway.VirtualServer{ID: "Pub", Tools: []gateway.ToolBinding{upperAlias, lowerAlias}}, oldPub.ContentTag))
			page, err = svc.ListManagedMcpUpstreamUses(ctx, op, "Peer", 100, "")
			must(t, err)
			checkPage(page, slices.DeleteFunc(want[:len(want)-1], func(use gateway.ManagedMcpUpstreamUse) bool {
				return use.PublicationID == "Pub" && use.Alias == "same"
			}), false, false)
			page, err = svc.ListManagedMcpUpstreamUses(ctx, op, "peer", 100, "")
			must(t, err)
			checkPage(page, []gateway.ManagedMcpUpstreamUse{{CapabilityID: "echo", Revision: "r2", UpstreamTool: "tool", PublicationID: "Pub", Alias: "same"}}, false, false)

			must(t, store.Close())
			page, err = svc.ListManagedMcpUpstreamUses(ctx, op, "Peer", 1, "")
			if err == nil || errors.Is(err, gateway.ErrNotFound) || errors.Is(err, gateway.ErrForbidden) {
				t.Fatalf("closed registry must fail the authorized read, not report absence or denial: %v", err)
			}
			checkPage(page, nil, false, false)
			page, err = svc.ListManagedMcpUpstreamUses(ctx, caller, "Peer", 1, "")
			wantError(t, err, gateway.ErrForbidden)
			checkPage(page, nil, false, false)
		})
	}
}

func checkNativePublicationIndex(t *testing.T, backend, dsn string) {
	t.Helper()
	ctx := t.Context()
	db, err := serverdb.Open(ctx, backend, dsn)
	must(t, err)
	defer func() { must(t, db.Close()) }()

	query := `SELECT COALESCE(GROUP_CONCAT(column_name ORDER BY seq_in_index), '')
FROM information_schema.statistics
WHERE table_schema=DATABASE() AND table_name='gateway_publications'
  AND index_name='gateway_published_revision' AND non_unique=1 AND sub_part IS NULL`
	if backend == "postgres" {
		query = `SELECT concat_ws(',', pg_get_indexdef(indexrelid, 1, false),
    pg_get_indexdef(indexrelid, 2, false), pg_get_indexdef(indexrelid, 3, false))
FROM pg_catalog.pg_index
WHERE indexrelid=to_regclass('gateway_published_revision') AND indrelid=to_regclass('gateway_publications')
  AND indisvalid AND indisready AND NOT indisunique AND indpred IS NULL AND indnkeyatts=3`
	}
	var columns string
	must(t, db.QueryRowContext(ctx, query).Scan(&columns))
	if columns != "namespace,capability_id,public_revision" {
		t.Fatalf("publication reverse index after reopen: got key columns %q", columns)
	}
}
