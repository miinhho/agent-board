package a2ahttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestOpaqueLookupKeys(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			var s *gateway.Service
			if driver == "sqlite" {
				s = registry(t)
			} else {
				store, err := storage.OpenServerStore(ctx, driver, dbtest.DSN(t, driver))
				must(t, err)
				t.Cleanup(func() { must(t, store.Close()) })
				s = gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == admin(alice.Namespace) })
			}
			const endpoint, destination = "https://provider.example/agent", "https://destination.example/events"
			must(t, s.PutUpstream(ctx, admin(alice.Namespace), gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: endpoint}))
			allowAgent(t, s, alice)
			id, err := s.BindA2ATask(ctx, alice, "agent", gateway.A2ATaskRoute{Endpoint: endpoint, UpstreamID: "remote"})
			must(t, err)
			task, err := s.ResolvePushTask(ctx, alice, "agent", id)
			must(t, err)
			for _, configID := range []string{"A", "A-", "B"} {
				r, err := task.Reserve(ctx, gateway.PushBinding{ID: configID, Destination: destination}, time.Now().Add(time.Minute))
				must(t, err)
				must(t, task.Settle(ctx, r, gateway.PushConfirmed))
			}
			relay, err := a2ahttp.NewPushRelay(s, a2ahttp.PushPolicy{
				RelayURL:     "https://relay.example/push",
				Destinations: []a2ahttp.PushDestination{{PushScope: a2ahttp.PushScope{Namespace: alice.Namespace, Capability: "agent", Upstream: endpoint, URL: destination}, Bearer: "test-bearer"}},
			}, roundTripFunc(func(*http.Request) (*http.Response, error) {
				t.Error("configuration reads and unknown handles must not reach the provider")
				return nil, errors.New("unexpected provider request")
			}), func(owner identity.Actor) bool { return owner == alice })
			must(t, err)
			h, err := relay.Handler("agent", principal(alice), nil)
			must(t, err)
			web := httptest.NewServer(h)
			t.Cleanup(web.Close)

			// Neither an encoder error nor truncation to a real handle is a lookup miss.
			for _, method := range []string{"GetTask", "CancelTask"} {
				invokeRPC(t, web.URL, method, fmt.Sprintf(`{"id":"%s\u0000suffix"}`, id), -32001)
			}
			for _, method := range []string{"GetTaskPushNotificationConfig", "DeleteTaskPushNotificationConfig"} {
				invokeRPC(t, web.URL, method, fmt.Sprintf(`{"taskId":%q,"id":"A\u0000suffix"}`, id), -32001)
			}
			page := func(token string) a2a.ListTaskPushConfigResponse {
				t.Helper()
				params, err := json.Marshal(map[string]any{"taskId": id, "pageToken": token, "pageSize": 1})
				must(t, err)
				var out a2a.ListTaskPushConfigResponse
				must(t, json.Unmarshal(invokeRPC(t, web.URL, "ListTaskPushNotificationConfigs", string(params), 0), &out))
				return out
			}
			// A < A\x00suffix < A- < B. The cursor need not name a stored config.
			first := page("A\x00suffix")
			if len(first.Configs) != 1 || first.Configs[0].ID != "A-" || first.NextPageToken != "A-" {
				t.Fatalf("wrong first page: %+v", first)
			}
			last := page(first.NextPageToken)
			if len(last.Configs) != 1 || last.Configs[0].ID != "B" || last.NextPageToken != "" {
				t.Fatalf("wrong continuation: %+v", last)
			}
		})
	}
}
