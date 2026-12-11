package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestA2ATaskWriteRequiresCurrentGrantAndEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"revoked grant", gateway.ErrNotFound},
		{"changed endpoint", gateway.ErrUpstream},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, err := OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			t.Cleanup(func() { must(store.Close()) })
			alice := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
			bob := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.User, SubjectID: "bob"}}
			upstream := gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: "https://agent.example/rpc"}
			capability := gateway.Capability{ID: "agent", Protocol: gateway.A2A, UpstreamID: upstream.ID, Permission: "agent.send"}
			grant := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: capability.Permission}
			must(store.PutUpstream(ctx, alice.Namespace, upstream))
			must(store.PutCapability(ctx, alice.Namespace, capability))
			must(store.SetGrant(ctx, alice.Namespace, grant, true))

			// This is the authorized route the in-flight send used before the registry change.
			target, err := store.ResolveA2A(ctx, alice, capability.ID)
			must(err)
			route := gateway.A2ATaskRoute{Endpoint: target.Endpoint, UpstreamID: "upstream-task", ContextID: "context", RegistryUpstreamID: target.UpstreamID}
			const key = "https://agent.example:443/rpc"
			if tc.want == gateway.ErrNotFound {
				must(store.SetGrant(ctx, alice.Namespace, grant, false))
			} else {
				moved := upstream
				moved.Endpoint += "/replacement"
				must(store.PutUpstream(ctx, alice.Namespace, moved))
			}

			// Exercise the write itself, without a service-layer gate masking a stale insert.
			if id, err := store.BindA2ATask(ctx, alice, capability.ID, key, route); id != "" || !errors.Is(err, tc.want) {
				t.Errorf("stale bind = (%q, %v), want no handle and %v", id, err, tc.want)
			}
			must(store.PutUpstream(ctx, bob.Namespace, upstream))
			grant.SubjectID = bob.SubjectID
			must(store.SetGrant(ctx, bob.Namespace, grant, true))
			svc := gateway.NewService(store, nil)
			id, err := svc.BindA2ATask(ctx, bob, capability.ID, route)
			must(err)
			if got, err := svc.ResolveA2ATask(ctx, bob, capability.ID, id); err != nil || got != route {
				t.Fatalf("current owner's task route = (%+v, %v), want %+v", got, err, route)
			}
		})
	}
}
