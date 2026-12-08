package a2ahttp_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestPushCreateRecovery(t *testing.T) {
	for _, saved := range []bool{false, true} {
		t.Run(fmt.Sprintf("provider-accepted-before-disconnect=%t", saved), func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "registry.db")
			op := admin(alice.TenantID)
			var mu sync.Mutex
			var remote a2a.PushConfig
			var creates, gets int
			var accepted bool
			snapshot := func() (a2a.PushConfig, int, int) { mu.Lock(); defer mu.Unlock(); return remote, creates, gets }
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID, Method string
					Params     a2a.PushConfig
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				defer mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				switch req.Method {
				case "CreateTaskPushNotificationConfig":
					creates++
					if creates == 1 {
						remote = req.Params
						accepted = saved
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					if accepted || req.Params.ID != remote.ID || req.Params.TaskID != remote.TaskID || req.Params.Auth.Credentials != remote.Auth.Credentials {
						t.Error("retry duplicated or changed the provider registration")
					}
					accepted = true
				case "GetTaskPushNotificationConfig":
					gets++
					if req.Params.ID != remote.ID || req.Params.TaskID != remote.TaskID {
						t.Error("looked up a different provider registration")
					}
					if !accepted {
						_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"error":{"code":-32001,"message":"not found"}}`, req.ID)
						return
					}
				default:
					t.Errorf("unexpected provider method: %s", req.Method)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": remote})
			}))
			t.Cleanup(provider.Close)
			received := make(chan a2a.TaskID, 1)
			dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var ev a2a.StreamResponse
				if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
					t.Error(err)
					return
				}
				received <- ev.TaskInfo().TaskID
				w.WriteHeader(204)
			}))
			t.Cleanup(dest.Close)
			open := func() (*gateway.Service, *gateway.SQLiteStore, *httptest.Server, *a2ahttp.PushRelay) {
				db, err := gateway.OpenSQLite(ctx, path)
				must(t, err)
				svc := gateway.NewService(db, func(p identity.Principal) bool { return p == op })
				relay, err := a2ahttp.NewPushRelay(svc, a2ahttp.PushPolicy{RelayURL: "https://relay.example/notify", Destinations: []a2ahttp.PushDestination{{Tenant: alice.TenantID, Capability: "agent", Upstream: provider.URL, URL: dest.URL, Bearer: "fixture-delivery"}}}, nil)
				must(t, err)
				h, err := relay.Handler("agent", principal(alice))
				must(t, err)
				return svc, db, httptest.NewServer(h), relay
			}
			s, db, web, relay := open()
			up := gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL}
			must(t, s.PutUpstream(ctx, op, up))
			allowAgent(t, s, alice)
			id, err := s.BindA2ATask(ctx, alice, "agent", gateway.A2ATaskRoute{Endpoint: provider.URL, UpstreamID: "remote-task", ContextID: "conversation"})
			must(t, err)
			lookup := fmt.Sprintf(`{"taskId":%q,"id":"updates"}`, id)
			params := fmt.Sprintf(`{"taskId":%q,"id":"updates","url":%q}`, id, dest.URL)
			if saved {
				params = fmt.Sprintf(`{"taskId":%q,"url":%q}`, id, dest.URL)
			}
			notify := func(want int) {
				t.Helper()
				r, _, _ := snapshot()
				body, err := json.Marshal(a2a.StreamResponse{Event: a2a.NewStatusUpdateEvent(a2a.TaskInfo{TaskID: "remote-task", ContextID: "conversation"}, a2a.TaskStateWorking, nil)})
				must(t, err)
				req := httptest.NewRequest("POST", relay.Path(), bytes.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+r.Auth.Credentials)
				w := httptest.NewRecorder()
				relay.ServeHTTP(w, req)
				if w.Code != want {
					t.Fatalf("callback status=%d, want %d", w.Code, want)
				}
			}
			const create = "CreateTaskPushNotificationConfig"
			invokeRPC(t, web.URL, create, params, -32603)
			notify(401)
			web.Close()
			must(t, db.Close())
			_, db, web, relay = open()
			invokeRPC(t, web.URL, "GetTaskPushNotificationConfig", lookup, -32001)
			var listed a2a.ListTaskPushConfigResponse
			must(t, json.Unmarshal(invokeRPC(t, web.URL, "ListTaskPushNotificationConfigs", lookup, 0), &listed))
			if len(listed.Configs) != 0 {
				t.Fatal("pending registration was listed as active")
			}
			notify(401)
			var cfg a2a.PushConfig
			must(t, json.Unmarshal(invokeRPC(t, web.URL, create, params, 0), &cfg))
			if cfg.TaskID != a2a.TaskID(id) || cfg.ID == "" || (!saved && cfg.ID != "updates") || cfg.URL != dest.URL {
				t.Fatalf("wrong restored public config: %+v", cfg)
			}
			lookup = fmt.Sprintf(`{"taskId":%q,"id":%q}`, id, cfg.ID)
			invokeRPC(t, web.URL, create, fmt.Sprintf(`{"taskId":%q,"id":%q,"url":%q}`, id, cfg.ID, dest.URL), 0)
			_, c, g := snapshot()
			if g != 1 || saved && c != 1 || !saved && c != 2 {
				t.Fatalf("recovery calls: Get=%d, Create=%d (provider saved=%t)", g, c, saved)
			}
			web.Close()
			must(t, db.Close())
			s, db, web, relay = open()
			t.Cleanup(web.Close)
			t.Cleanup(func() { must(t, db.Close()) })
			invokeRPC(t, web.URL, "GetTaskPushNotificationConfig", lookup, 0)
			notify(204)
			if got := <-received; string(got) != id {
				t.Fatalf("delivery after restart addressed %s, want %s", got, id)
			}
			up.Endpoint += "/replacement"
			must(t, s.PutUpstream(ctx, op, up))
			notify(401)
		})
	}
}
