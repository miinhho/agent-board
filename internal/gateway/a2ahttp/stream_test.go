package a2ahttp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestStreamStartupBoundsFirstProtocolEvent(t *testing.T) {
	const startup = 300 * time.Millisecond
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ ID string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": keepalive\n\n")
		if r.URL.Path == "/stall" {
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		const task = `"task":{"id":"remote","contextId":"context","status":{"state":%q}}`
		_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"result\":{"+task+"}}\n\n", req.ID, "TASK_STATE_WORKING")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-time.After(2 * startup):
			if r.URL.Path == "/missing-snapshot" {
				_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"result\":{\"statusUpdate\":{\"taskId\":\"remote\",\"contextId\":\"context\",\"status\":{\"state\":\"TASK_STATE_COMPLETED\"}}}}\n\n", req.ID)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				return
			}
			_, _ = fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%q,\"result\":{"+task+"}}\n\n", req.ID, "TASK_STATE_COMPLETED")
		}
	}))
	t.Cleanup(provider.Close)

	store, err := gateway.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	operator := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "operator"}}
	caller := identity.Actor{Namespace: operator.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "caller"}}
	svc := gateway.NewService(store, func(p identity.Actor) bool { return p == operator })
	client := *provider.Client()
	client.Timeout = startup
	endpoint := &messageEndpoint{capabilityID: "agent", service: svc, upstream: &client}
	handler := ingress.Authenticate(func(context.Context) (identity.Actor, bool) { return caller, true }, func(ctx context.Context, p identity.Actor) error {
		_, err := svc.ResolveA2A(ctx, p, "agent")
		return err
	}, captureMessageData(a2asrv.NewJSONRPCHandler(endpoint)))
	for _, path := range []string{"/stall", "/healthy", "/missing-snapshot"} {
		t.Run(path[1:], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + path}); err != nil {
				t.Fatal(err)
			}
			if err := svc.PutCapability(ctx, operator, gateway.Capability{ID: "agent", UpstreamID: "provider", Protocol: gateway.A2A, Permission: "send"}); err != nil {
				t.Fatal(err)
			}
			if err := svc.SetGrant(ctx, operator, gateway.Grant{SubjectID: caller.SubjectID, Kind: caller.Kind, Permission: "send"}, true); err != nil {
				t.Fatal(err)
			}
			const body = `{"jsonrpc":"2.0","id":42,"method":"SendStreamingMessage","params":{"message":{"role":"ROLE_USER","messageId":"caller-id","parts":[{"text":"work"}]}}}`
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/agent", strings.NewReader(body))
			req.Header.Set("Accept", "application/json, text/event-stream")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			got := w.Body.String()
			if ctx.Err() != nil {
				t.Fatalf("stream did not complete before caller deadline: %s", got)
			}
			if path == "/stall" {
				var reply struct{ Error struct{ Code int } }
				if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || reply.Error.Code != -32603 {
					t.Fatalf("expected startup error, got %s (%v)", got, err)
				}
			} else if path == "/missing-snapshot" {
				terminal := strings.Index(got, `"statusUpdate"`)
				if terminal < 0 || !strings.Contains(got[terminal:], `"code":-32603`) {
					t.Fatalf("expected terminal status and a snapshot timeout, got %s", got)
				}
			} else if !strings.Contains(got, "TASK_STATE_WORKING") || !strings.Contains(got, "TASK_STATE_COMPLETED") || strings.Contains(got, `"error"`) {
				t.Fatalf("established stream did not complete cleanly: %s", got)
			}
		})
	}
}
