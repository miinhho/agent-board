package gateway_test

import (
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type storePair [2]*storage.ServerStore

func concurrently(fn func(int) error) (errs [2]error) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range errs {
		wg.Go(func() { <-start; errs[i] = fn(i) })
	}
	close(start)
	wg.Wait()
	return errs
}

func openPair(t *testing.T, driver, dsn string) (p storePair) {
	t.Helper()
	// Race initialization on an empty schema from independent connection pools.
	errs := concurrently(func(i int) error {
		var err error
		p[i], err = storage.OpenServerStore(t.Context(), driver, dsn)
		return err
	})
	for _, s := range p {
		if s != nil {
			t.Cleanup(func() {
				if err := s.Close(); err != nil {
					t.Error(err)
				}
			})
		}
	}
	for _, err := range errs {
		must(t, err)
	}
	return p
}
func (p storePair) reopen(t *testing.T, driver, dsn string) storePair {
	t.Helper()
	for _, s := range p {
		must(t, s.Close())
	}
	return openPair(t, driver, dsn)
}

func TestServerRegistry(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			dsn := dbtest.DSN(t, driver)
			p := openPair(t, driver, dsn)
			owner := principal("n"+strings.Repeat("a", 62), strings.Repeat("é", 128), identity.User)
			namespace := owner.Namespace
			u := gateway.Upstream{ID: "Peer", Protocol: gateway.MCP, Endpoint: "https://example.test/MCP"}
			must(t, p[0].PutUpstream(ctx, namespace, u))
			must(t, p[1].PutUpstream(ctx, namespace, u))
			changed := u
			changed.Protocol = gateway.A2A
			wantError(t, p[1].PutUpstream(ctx, namespace, changed), gateway.ErrConflict)
			changed.ID = "peer"
			must(t, p[1].PutUpstream(ctx, namespace, changed))
			peers, err := p[0].ListUpstreams(ctx, namespace)
			must(t, err)
			if !reflect.DeepEqual(peers, []gateway.Upstream{u, changed}) {
				t.Fatalf("case-distinct peers: %v", peers)
			}
			cap := gateway.Capability{ID: "Format", Revision: "v1", Permission: "Use", Command: &gateway.CommandTarget{ID: "fmt", Revision: "build-1"}, InputSchema: `{"type":"object","description":"` + strings.Repeat("x", 70000) + `"}`, OutputSchema: `{"type":"object"}`, Description: "Résumé\x00" + strings.Repeat("y", 70000)}
			must(t, p[0].PutCapability(ctx, namespace, cap))
			must(t, p[1].PutCapability(ctx, namespace, cap))
			bad := cap
			bad.Description += " "
			wantError(t, p[1].PutCapability(ctx, namespace, bad), gateway.ErrConflict)
			bad = cap
			bad.Command = &gateway.CommandTarget{ID: cap.Command.ID, Revision: "build-2"}
			wantError(t, p[1].PutCapability(ctx, namespace, bad), gateway.ErrConflict)
			bad = cap
			bad.Permission = "use"
			wantError(t, p[1].PutCapability(ctx, namespace, bad), gateway.ErrConflict)
			g := gateway.Grant{Kind: owner.Kind, SubjectID: owner.SubjectID, Permission: cap.Permission}
			must(t, p[0].SetGrant(ctx, namespace, g, true))
			must(t, p[1].SetGrant(ctx, namespace, g, true))
			// A different public revision has its own grant, not the grant on v1.
			v2 := cap
			v2.Revision, v2.Permission = "v2", "use"
			must(t, p[0].PutCapability(ctx, namespace, v2))
			_, err = p[1].ResolveRevision(ctx, owner, v2.ID, v2.Revision)
			wantError(t, err, gateway.ErrNotFound)
			mcp := gateway.Capability{ID: "format", Protocol: gateway.MCP, UpstreamID: u.ID, UpstreamTool: "fmt", Permission: g.Permission, Description: "legacy"}
			must(t, p[0].PutCapability(ctx, namespace, mcp))
			mcp.Description = "updated"
			must(t, p[1].PutCapability(ctx, namespace, mcp))
			agent := gateway.Capability{ID: "Agent", Protocol: gateway.A2A, UpstreamID: changed.ID, Permission: "none"}
			missing := agent
			missing.UpstreamID = u.ID
			wantError(t, p[0].PutCapability(ctx, namespace, missing), gateway.ErrNotFound)
			tool := mcp
			tool.ID = agent.ID
			es := concurrently(func(i int) error {
				if i == 0 {
					return p[i].PutCapability(ctx, namespace, agent)
				}
				return p[i].PutCapability(ctx, namespace, tool)
			})
			switch {
			case es[0] == nil:
				wantError(t, es[1], gateway.ErrConflict)
			case es[1] == nil:
				wantError(t, es[0], gateway.ErrConflict)
			default:
				t.Fatalf("both capability registrations failed: %v", es)
			}
			binding := gateway.ToolBinding{Alias: "Fmt", CapabilityID: cap.ID, Revision: cap.Revision}
			sets := [2]gateway.VirtualServer{{ID: "server", Tools: []gateway.ToolBinding{binding, {Alias: "fmt", CapabilityID: mcp.ID}}}, {ID: "server", Tools: []gateway.ToolBinding{{Alias: "other", CapabilityID: cap.ID, Revision: cap.Revision}}}}
			es = concurrently(func(i int) error { return p[i].PutVirtualServer(ctx, namespace, sets[i]) })
			for _, e := range es {
				must(t, e)
			}
			routes, err := p[0].ListTools(ctx, owner, "server")
			must(t, err)
			other := len(routes) == 1 && routes[0].Alias == "other"
			formats := len(routes) == 2 && routes[0].Alias == "Fmt" && routes[1].Alias == "fmt"
			if !other && !formats {
				t.Fatal("mixed publications after concurrent replacement")
			}
			must(t, p[0].PutVirtualServer(ctx, namespace, sets[0]))
			wantError(t, p[1].PutVirtualServer(ctx, namespace, gateway.VirtualServer{ID: "server", Tools: []gateway.ToolBinding{{Alias: "missing", CapabilityID: cap.ID, Revision: "absent"}}}), gateway.ErrNotFound)
			p = p.reopen(t, driver, dsn)
			caps, err := p[0].ListCapabilities(ctx, owner)
			must(t, err)
			var foundCommand, foundMCP bool
			for _, got := range caps {
				switch got.ID {
				case cap.ID:
					if !reflect.DeepEqual(got, cap) {
						t.Fatal("revision or large contract changed after restart")
					}
					foundCommand = true
				case mcp.ID:
					if got != mcp {
						t.Fatal("legacy metadata did not survive restart")
					}
					foundMCP = true
				}
			}
			if !foundCommand || !foundMCP {
				t.Fatal("authorized capability missing after restart")
			}
			for _, actor := range []identity.Actor{principal("other", owner.SubjectID, owner.Kind), principal(namespace, owner.SubjectID, identity.Workload), principal(namespace, strings.ToUpper(owner.SubjectID), owner.Kind)} {
				_, err := p[0].ResolveTool(ctx, actor, "server", "Fmt")
				wantError(t, err, gateway.ErrNotFound)
			}
			r, err := p[0].ResolveTool(ctx, owner, "server", "Fmt")
			must(t, err)
			if r.Command == nil || *r.Command != *cap.Command || r.Revision != cap.Revision || r.InputSchema != cap.InputSchema || r.Description != cap.Description {
				t.Fatal("published command moved or lost its contract")
			}
			r, err = p[1].ResolveTool(ctx, owner, "server", "fmt")
			must(t, err)
			if r.Endpoint != u.Endpoint || r.UpstreamTool != mcp.UpstreamTool {
				t.Fatalf("unexpected MCP target: %+v", r)
			}
			otherOwner := owner
			otherOwner.Namespace = "other"
			otherUpstream := u
			otherUpstream.Endpoint = "https://other.example.test/mcp"
			must(t, p[0].PutUpstream(ctx, otherOwner.Namespace, otherUpstream))
			must(t, p[0].PutCapability(ctx, otherOwner.Namespace, mcp))
			must(t, p[0].PutVirtualServer(ctx, otherOwner.Namespace, gateway.VirtualServer{ID: "server", Tools: []gateway.ToolBinding{{Alias: "fmt", CapabilityID: mcp.ID}}}))
			_, err = p[1].ResolveTool(ctx, otherOwner, "server", "fmt")
			wantError(t, err, gateway.ErrNotFound)
			must(t, p[0].SetGrant(ctx, otherOwner.Namespace, gateway.Grant{Kind: owner.Kind, SubjectID: owner.SubjectID, Permission: mcp.Permission}, true))
			r, err = p[1].ResolveTool(ctx, otherOwner, "server", "fmt")
			must(t, err)
			if r.Endpoint != otherUpstream.Endpoint {
				t.Fatalf("same alias resolved outside its namespace: %+v", r)
			}
			must(t, p[0].PutVirtualServer(ctx, namespace, sets[1]))
			must(t, p[0].CheckVirtualServer(ctx, namespace, "server"))
			ids, err := p[1].DiscoverVirtualServers(ctx, owner, func(gateway.CommandBinding) bool { return false })
			must(t, err)
			if len(ids) != 0 {
				t.Fatal("discovery showed ineligible command")
			}
			ids, err = p[1].ListVirtualServers(ctx, owner)
			must(t, err)
			if !reflect.DeepEqual(ids, []string{"server"}) {
				t.Fatalf("registry discovery: %v", ids)
			}
			must(t, p[1].SetGrant(ctx, namespace, g, false))
			_, err = p[0].ResolveRevision(ctx, owner, cap.ID, cap.Revision)
			wantError(t, err, gateway.ErrNotFound)
			_, err = p[0].ResolveTool(ctx, owner, "server", "other")
			wantError(t, err, gateway.ErrNotFound)
		})
	}
}

func TestServerTaskAndPushRecovery(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			dsn := dbtest.DSN(t, driver)
			p := openPair(t, driver, dsn)
			alice := principal("namespace", "Alice", identity.User)
			bob := principal("namespace", "alice", identity.User)
			u := gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: "https://provider.test/A" + strings.Repeat("z", 3900)}
			c := gateway.Capability{ID: "agent", Protocol: gateway.A2A, UpstreamID: u.ID, Permission: "send"}
			g := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: c.Permission}
			must(t, p[0].RegisterA2AInterface(ctx, alice.Namespace, u.ID, u.Endpoint, false, true))
			must(t, p[0].PutCapability(ctx, alice.Namespace, c))
			must(t, p[0].SetGrant(ctx, alice.Namespace, g, true))
			bg := g
			bg.SubjectID = bob.SubjectID
			must(t, p[1].SetGrant(ctx, bob.Namespace, bg, true))
			stream, push, err := p[1].A2AFeatures(ctx, alice, c.ID, u.Endpoint)
			must(t, err)
			if stream || !push {
				t.Fatalf("registered features: %t %t", stream, push)
			}
			route := gateway.A2ATaskRoute{Endpoint: u.Endpoint, UpstreamID: "Task\x00" + strings.Repeat("p", 70000), ContextID: "上下文\x00" + strings.Repeat("c", 70000)}
			var handles [2]string
			es := concurrently(func(i int) error {
				var err error
				handles[i], err = gateway.NewService(p[i], nil).BindA2ATask(ctx, alice, c.ID, route)
				return err
			})
			for _, e := range es {
				must(t, e)
			}
			h := handles[0]
			if h == "" || h != handles[1] {
				t.Fatal("concurrent task replay returned different handles")
			}
			_, err = gateway.NewService(p[1], nil).BindA2ATask(ctx, bob, c.ID, route)
			wantError(t, err, gateway.ErrUpstream)
			_, err = p[1].ResolveA2ATask(ctx, bob, c.ID, h)
			wantError(t, err, gateway.ErrNotFound)
			newRoute := route
			newRoute.ContextID += "!"
			_, err = gateway.NewService(p[1], nil).BindA2ATask(ctx, alice, c.ID, newRoute)
			wantError(t, err, gateway.ErrUpstream)
			b := gateway.PushBinding{Destination: "https://receiver.test/" + strings.Repeat("A", 4000), Token: strings.Repeat("T", 4096)}
			b.Access = gateway.PushCredentialRef{AuthorityID: "authority", CredentialID: "creator"}
			b.RelayURL = "https://relay.example/callback"
			rebound := b
			rebound.Access.CredentialID = "later-credential"
			until := time.Now().Add(time.Hour)
			var reservations [2]gateway.PushReservation
			es = concurrently(func(i int) error {
				var err error
				reservations[i], err = p[i].PushBindingsForTask(h).Reserve(ctx, b, until)
				return err
			})
			winner := 0
			if es[0] != nil {
				winner = 1
			}
			must(t, es[winner])
			wantError(t, es[1-winner], gateway.ErrConflict)
			first := reservations[winner]
			if first.ID == "" || first.RemoteID == "" || first.Credential == "" {
				t.Fatal("missing reservation identity")
			}
			task := p[0].PushBindingsForTask(h)
			_, err = task.Binding(ctx, first.ID)
			wantError(t, err, gateway.ErrNotFound)
			_, err = gateway.NewService(p[1], nil).ResolvePushDelivery(ctx, first.Credential)
			wantError(t, err, gateway.ErrNotFound)
			must(t, task.Settle(ctx, first, gateway.PushUncertain))
			expired, err := task.Reserve(ctx, b, time.Now().Add(-time.Minute))
			must(t, err)
			p = p.reopen(t, driver, dsn)
			task = p[0].PushBindingsForTask(h)
			_, err = task.Reserve(ctx, rebound, until)
			wantError(t, err, gateway.ErrConflict)
			movedRelay := b
			movedRelay.RelayURL += "/changed"
			_, err = task.Reserve(ctx, movedRelay, until)
			wantError(t, err, gateway.ErrConflict)
			recovered, err := task.Reserve(ctx, b, until)
			must(t, err)
			if !recovered.Retry || recovered.PushBinding != first.PushBinding || recovered.Credential != first.Credential {
				t.Fatal("takeover changed provider registration")
			}
			wantError(t, task.Settle(ctx, expired, gateway.PushConfirmed), gateway.ErrConflict)
			must(t, task.Settle(ctx, recovered, gateway.PushConfirmed))
			p = p.reopen(t, driver, dsn)
			task = p[0].PushBindingsForTask(h)
			svc := gateway.NewService(p[1], nil)
			active, err := task.Reserve(ctx, b, until)
			must(t, err)
			if !active.Retry || active.Credential != "" || active.PushBinding != first.PushBinding {
				t.Fatal("confirmed replay attempted provider registration")
			}
			d, err := svc.ResolvePushDelivery(ctx, first.Credential)
			must(t, err)
			route.RegistryUpstreamID = u.ID
			if d.Task != h || d.Capability != c.ID || d.Owner != alice || d.A2ATaskRoute != route || d.Token != b.Token || d.Destination != b.Destination || d.Access != b.Access || d.RelayURL != b.RelayURL {
				t.Fatal("delivery changed owner, route or callback data")
			}
			_, err = task.Reserve(ctx, rebound, until)
			wantError(t, err, gateway.ErrConflict)
			wrong := b
			wrong.ID = first.ID
			wrong.Token = strings.ToLower(b.Token)
			_, err = task.Reserve(ctx, wrong, until)
			wantError(t, err, gateway.ErrInvalid)
			wrong.ID = "explicit"
			r, err := task.Reserve(ctx, wrong, until)
			must(t, err)
			must(t, task.Settle(ctx, r, gateway.PushRejected))
			wrong.Token = "ok"
			r2, err := task.Reserve(ctx, wrong, until)
			must(t, err)
			if r.RemoteID == r2.RemoteID {
				t.Fatal("rejected provider identity reused")
			}
			must(t, task.Settle(ctx, r2, gateway.PushConfirmed))
			rows, err := task.Bindings(ctx, "", 1, true)
			must(t, err)
			if len(rows) != 1 {
				t.Fatalf("first push page length: %d", len(rows))
			}
			more, err := task.Bindings(ctx, rows[0].ID, 10, true)
			must(t, err)
			if len(more) != 1 || rows[0].ID >= more[0].ID {
				t.Fatal("push pagination missing or repeating binding")
			}
			must(t, p[1].SetGrant(ctx, alice.Namespace, g, false))
			_, err = svc.ResolvePushDelivery(ctx, first.Credential)
			wantError(t, err, gateway.ErrNotFound)
			_, err = svc.BindA2ATask(ctx, alice, c.ID, route)
			wantError(t, err, gateway.ErrNotFound)
			must(t, p[1].SetGrant(ctx, alice.Namespace, g, true))
			moved := u
			moved.Endpoint = strings.Replace(u.Endpoint, "/A", "/a", 1)
			must(t, p[1].PutUpstream(ctx, alice.Namespace, moved))
			_, err = svc.ResolvePushDelivery(ctx, first.Credential)
			wantError(t, err, gateway.ErrNotFound)
			_, err = svc.BindA2ATask(ctx, alice, c.ID, route)
			wantError(t, err, gateway.ErrUpstream)
			_, err = svc.ResolveA2ATask(ctx, alice, c.ID, h)
			wantError(t, err, gateway.ErrNotFound)
			must(t, p[0].PutUpstream(ctx, alice.Namespace, u))
			stream, push, err = p[0].A2AFeatures(ctx, alice, c.ID, u.Endpoint)
			must(t, err)
			if !stream || !push {
				t.Fatal("explicit registration inherited stale card policy")
			}
			must(t, task.Remove(ctx, first.PushBinding))
			_, err = svc.ResolvePushDelivery(ctx, first.Credential)
			wantError(t, err, gateway.ErrNotFound)
			_, err = task.Binding(ctx, first.ID)
			wantError(t, err, gateway.ErrNotFound)
			_, err = svc.ResolvePushDelivery(ctx, r2.Credential)
			must(t, err)
		})
	}
}
