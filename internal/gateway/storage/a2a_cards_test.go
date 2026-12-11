package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestCardRegistrationSurvivesReopen(t *testing.T) {
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			type store interface {
				gateway.Store
				Close() error
			}
			ctx := t.Context()
			var open func(context.Context) (store, error)
			if engine == "sqlite" {
				path := filepath.Join(t.TempDir(), "gateway.sqlite")
				open = func(ctx context.Context) (store, error) { return OpenSQLite(ctx, path) }
			} else {
				dsn := dbtest.DSN(t, engine)
				open = func(ctx context.Context) (store, error) { return OpenServerStore(ctx, engine, dsn) }
			}
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			openStore := func() store {
				t.Helper()
				s, err := open(ctx)
				check(err)
				t.Cleanup(func() { check(s.Close()) })
				return s
			}
			s := openStore()
			actor := identity.Actor{Namespace: "work", Principal: identity.Principal{Kind: identity.User, SubjectID: "reader"}}
			const endpoint = "https://agent.example/rpc"
			mkPeer := gateway.Upstream{ID: "tools", Protocol: gateway.MCP, Endpoint: "https://tools.example/mcp"}
			check(s.PutUpstream(ctx, actor.Namespace, mkPeer))
			if err := s.RegisterA2AInterface(ctx, actor.Namespace, mkPeer.ID, endpoint, false, true); !errors.Is(err, gateway.ErrConflict) {
				t.Fatalf("register card over existing MCP upstream: %v", err)
			}
			check(s.RegisterA2AInterface(ctx, actor.Namespace, "peer", endpoint, false, true))
			check(s.PutCapability(ctx, actor.Namespace, gateway.Capability{ID: "agent", Protocol: gateway.A2A, UpstreamID: "peer", Permission: "invoke"}))
			check(s.SetGrant(ctx, actor.Namespace, gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: "invoke"}, true))
			check(s.Close())

			s = openStore()
			upstreams, err := s.ListUpstreams(ctx, actor.Namespace)
			check(err)
			if len(upstreams) != 2 || upstreams[1] != mkPeer {
				t.Fatalf("rejected registration changed the existing upstream: %+v", upstreams)
			}
			assertFeatures := func(endpoint string, wantStreaming, wantPush bool) {
				t.Helper()
				streaming, push, err := s.A2AFeatures(ctx, actor, "agent", endpoint)
				check(err)
				if streaming != wantStreaming || push != wantPush {
					t.Fatalf("features for %s: streaming=%t push=%t, want %t %t", endpoint, streaming, push, wantStreaming, wantPush)
				}
			}
			assertFeatures(endpoint, false, true)
			const replacement = "https://agent.example/replacement"
			check(s.PutUpstream(ctx, actor.Namespace, gateway.Upstream{ID: "peer", Protocol: gateway.A2A, Endpoint: replacement}))
			assertFeatures(replacement, true, true)
			if _, _, err := s.A2AFeatures(ctx, actor, "agent", endpoint); !errors.Is(err, gateway.ErrNotFound) {
				t.Fatalf("old card endpoint still resolves after replacement: %v", err)
			}
		})
	}
}
