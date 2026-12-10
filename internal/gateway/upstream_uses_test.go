package gateway_test

import (
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestManagedMcpUpstreamUses(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			var store interface {
				gateway.Store
				Close() error
			}
			if backend == "sqlite" {
				s, err := gateway.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
				must(t, err)
				store = s
			} else {
				s, err := gateway.OpenServerStore(ctx, backend, dbtest.DSN(t, backend))
				must(t, err)
				store = s
			}
			t.Cleanup(func() { must(t, store.Close()) })

			op := principal("work", "operator", identity.User)
			otherOp := principal("other", "operator", identity.User)
			caller := principal("work", "consumer", identity.User)
			svc := gateway.NewService(store, func(a identity.Actor) bool { return a == op || a == otherOp })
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
			publish(op, "pub", lowerAlias)
			publish(op, "trail", firstTail, gateway.ToolBinding{Alias: "last", CapabilityID: "tail", Revision: "r1"})
			publish(otherOp, "Pub", lowerAlias, gateway.ToolBinding{Alias: "leak", CapabilityID: "echo", Revision: "r1"})

			want := []gateway.ManagedMcpUpstreamUse{
				{CapabilityID: "echo", UpstreamTool: "tool", PublicationID: "Legacy", Alias: "legacy"},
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
			checkPage(page, slices.Delete(want[:len(want)-1], 2, 3), false, false)
			page, err = svc.ListManagedMcpUpstreamUses(ctx, op, "peer", 100, "")
			must(t, err)
			checkPage(page, []gateway.ManagedMcpUpstreamUse{{CapabilityID: "echo", Revision: "r2", UpstreamTool: "tool", PublicationID: "Pub", Alias: "same"}}, false, false)

			must(t, store.Close())
			page, err = svc.ListManagedMcpUpstreamUses(ctx, op, "Peer", 1, "")
			if err == nil || errors.Is(err, gateway.ErrNotFound) {
				t.Fatalf("closed registry must fail the read, not report an absent upstream: %v", err)
			}
			checkPage(page, nil, false, false)
		})
	}
}
