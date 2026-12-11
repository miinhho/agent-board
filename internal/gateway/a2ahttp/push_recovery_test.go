package a2ahttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestPushCreateRecovery(t *testing.T) {
	for _, tc := range []struct {
		first         string
		gets, creates int
	}{{"unconfirmed", 1, 2}, {"accepted", 1, 1}, {"rejected", 0, 2}, {"late", 2, 2}, {"late-unavailable", 3, 2}} {
		first := tc.first
		late := first == "late" || first == "late-unavailable"
		t.Run(first, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "registry.db")
			op := admin(alice.Namespace)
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
						if first == "rejected" {
							_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"error":{"code":-32602,"message":"invalid params"}}`, req.ID)
							return
						}
						accepted = first == "accepted"
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					if first == "rejected" {
						if req.Params.ID == remote.ID || req.Params.Auth.Credentials == remote.Auth.Credentials {
							t.Error("corrected registration reused rejected provider credential or ID")
						}
						remote = req.Params
					} else if req.Params.ID != remote.ID || req.Params.TaskID != remote.TaskID || req.Params.Auth.Credentials != remote.Auth.Credentials {
						t.Error("retry changed the provider registration")
					} else if accepted {
						if !late || creates != 2 || gets != 1 {
							t.Error("unexpected duplicate create")
						}
						_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"error":{"code":-32602,"message":"ID already registered"}}`, req.ID)
						return
					}
					accepted = true
				case "GetTaskPushNotificationConfig":
					gets++
					if req.Params.ID != remote.ID || req.Params.TaskID != remote.TaskID {
						t.Error("looked up a different provider registration")
					}
					if !accepted {
						_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"error":{"code":-32001,"message":"not found"}}`, req.ID)
						// Commit the original Create after taking the not-found
						// snapshot, before the caller can issue its retry Create.
						accepted = late
						return
					}
					if first == "late-unavailable" && gets == 2 {
						w.WriteHeader(http.StatusServiceUnavailable)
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
			open := func() (*gateway.Service, *storage.SQLiteStore, *httptest.Server, *a2ahttp.PushRelay) {
				db, err := storage.OpenSQLite(ctx, path)
				must(t, err)
				svc := gateway.NewService(db, func(_ context.Context, p identity.Actor) bool { return p == op })
				relay, err := a2ahttp.NewPushRelay(svc, a2ahttp.PushPolicy{RelayURL: "https://relay.example/notify", Destinations: []a2ahttp.PushDestination{{PushScope: a2ahttp.PushScope{Namespace: alice.Namespace, Capability: "agent", Upstream: provider.URL, URL: dest.URL}, Bearer: "fixture-delivery"}}}, nil, func(owner identity.Actor) bool { return owner == alice })
				must(t, err)
				h, err := relay.Handler("agent", principal(alice), nil)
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
			if first == "accepted" {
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
			if first == "rejected" {
				invokeRPC(t, web.URL, create, params, -32602)
				params = fmt.Sprintf(`{"taskId":%q,"id":"updates","url":%q,"token":"corrected"}`, id, dest.URL)
			} else {
				invokeRPC(t, web.URL, create, params, -32603)
			}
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
			if first == "late-unavailable" {
				invokeRPC(t, web.URL, create, params, -32603)
				notify(401)
				invokeRPC(t, web.URL, "GetTaskPushNotificationConfig", lookup, -32001)
				web.Close()
				must(t, db.Close())
				_, db, web, relay = open()
			}
			// Drop the client's reply after the gateway has processed the request.
			// In the ID-less case, the caller cannot use a returned ID on retry.
			resp, err := rpc(ctx, web.URL, create, params)
			must(t, err)
			must(t, resp.Body.Close())
			must(t, json.Unmarshal(invokeRPC(t, web.URL, "ListTaskPushNotificationConfigs", lookup, 0), &listed))
			if len(listed.Configs) != 1 {
				t.Fatalf("expected one active registration before restart, got %v", listed.Configs)
			}
			active := listed.Configs[0]
			web.Close()
			must(t, db.Close())
			s, db, web, relay = open()
			t.Cleanup(web.Close)
			t.Cleanup(func() { must(t, db.Close()) })
			var cfg a2a.PushConfig
			must(t, json.Unmarshal(invokeRPC(t, web.URL, create, params, 0), &cfg))
			if cfg.ID == "" || cfg.ID != active.ID || cfg.TaskID != a2a.TaskID(id) || cfg.URL != dest.URL || first != "accepted" && cfg.ID != "updates" || first == "rejected" && cfg.Token != "corrected" {
				t.Fatalf("wrong replay: %+v (active ID %s)", cfg, active.ID)
			}
			lookup = fmt.Sprintf(`{"taskId":%q,"id":%q}`, id, cfg.ID)
			_, c, g := snapshot()
			if g != tc.gets || c != tc.creates {
				t.Fatalf("provider calls: got Get=%d Create=%d, want Get=%d Create=%d", g, c, tc.gets, tc.creates)
			}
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

func TestLatePushRejectionDoesNotDiscardSuccessor(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "registry.db")
	op := admin(alice.Namespace)
	db, err := storage.OpenSQLite(ctx, path)
	must(t, err)
	t.Cleanup(func() { must(t, db.Close()) })
	s := gateway.NewService(db, func(_ context.Context, p identity.Actor) bool { return p == op })
	const endpoint = "https://provider.example/agent"
	must(t, s.PutUpstream(ctx, op, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: endpoint}))
	allowAgent(t, s, alice)
	id, err := s.BindA2ATask(ctx, alice, "agent", gateway.A2ATaskRoute{Endpoint: endpoint, UpstreamID: "remote", ContextID: "thread"})
	must(t, err)
	task, err := s.ResolvePushTask(ctx, alice, "agent", id)
	must(t, err)
	other, err := storage.OpenSQLite(ctx, path)
	must(t, err)
	t.Cleanup(func() { must(t, other.Close()) })
	next := other.PushBindingsForTask(id)
	until := time.Now().Add(time.Minute)
	anon := gateway.PushBinding{Destination: "https://destination.example/callback", Token: "fixture"}
	for _, explicit := range []string{"one", "two"} {
		b := anon
		b.ID = explicit
		r, err := task.Reserve(ctx, b, until)
		must(t, err)
		must(t, task.Settle(ctx, r, gateway.PushConfirmed))
	}
	anon.Access = gateway.PushCredentialRef{AuthorityID: "authority", CredentialID: "original-credential"}
	anon.RelayURL = "https://relay.example/callback"
	rebound := anon
	rebound.Access.CredentialID = "replacement-credential"
	original, err := task.Reserve(ctx, anon, time.Now().Add(-time.Second))
	must(t, err)
	if _, err := next.Reserve(ctx, rebound, until); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("a later credential rebound the original pending attempt: %v", err)
	}
	moved := anon
	moved.RelayURL += "/changed"
	if _, err := next.Reserve(ctx, moved, until); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("a changed relay reused the original pending attempt: %v", err)
	}
	winner, err := next.Reserve(ctx, anon, until)
	must(t, err)
	if !winner.Retry || winner.ID == "" || winner.ID == "one" || winner.ID == "two" || winner.Credential != original.Credential || winner.RemoteID != original.RemoteID {
		t.Fatal("takeover lost the anonymous registration")
	}
	if _, err := task.Reserve(ctx, anon, until); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("unexpired provider attempt not exclusive: %v", err)
	}
	for _, confirmed := range []bool{false, true} {
		if confirmed {
			must(t, next.Settle(ctx, winner, gateway.PushConfirmed))
		}
		if err := task.Settle(ctx, original, gateway.PushRejected); !errors.Is(err, gateway.ErrConflict) {
			t.Fatalf("stale rejection accepted (confirmed=%t): %v", confirmed, err)
		}
	}
	d, err := s.ResolvePushDelivery(ctx, winner.Credential)
	must(t, err)
	if d.Task != id || d.Token != anon.Token || d.Destination != anon.Destination || d.Access != anon.Access {
		t.Fatalf("callback wasn't activated on the winning registration: %+v", d)
	}
	replay, err := task.Reserve(ctx, anon, until)
	must(t, err)
	if replay.ID != winner.ID || replay.Credential != "" {
		t.Fatal("late rejection discarded active replay identity")
	}
	if _, err := next.Reserve(ctx, rebound, until); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("a later credential rebound the confirmed registration: %v", err)
	}
	// Deleting the anonymous registration must also release its replay key,
	// without affecting independent caller-assigned IDs.
	must(t, task.Remove(ctx, replay.PushBinding))
	replacement, err := next.Reserve(ctx, rebound, until)
	must(t, err)
	if replacement.ID == winner.ID || replacement.Retry {
		t.Fatal("deleted registration still claimed the replay key")
	}
	for _, explicit := range []string{"one", "two"} {
		b, err := task.Binding(ctx, explicit)
		must(t, err)
		if b.Destination != anon.Destination {
			t.Fatalf("lost independent registration %s", explicit)
		}
	}
}
