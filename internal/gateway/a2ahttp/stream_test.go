package a2ahttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/internal/ingress"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type marshalRPCParams func() ([]byte, error)

func (f marshalRPCParams) MarshalJSON() ([]byte, error) { return f() }

func TestRPCAdmissionRunsAfterSerialization(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("request reached upstream after admission refused")
	}))
	defer provider.Close()
	serialized := false
	params := marshalRPCParams(func() ([]byte, error) {
		serialized = true
		return []byte(`{}`), nil
	})
	refused := errors.New("admission refused")
	_, _, err := requestRPC(t.Context(), provider.Client(), provider.URL, "SendMessage", params, "application/json", func(context.Context) error {
		if !serialized {
			t.Error("admission ran before serializing the request")
		}
		return refused
	})
	if !errors.Is(err, refused) {
		t.Fatalf("dispatch error = %v, want refusal", err)
	}
}

type taskBindBarrier struct {
	gateway.Store
	entered chan struct{}
	release chan struct{}
}

func (b taskBindBarrier) BindA2ATask(ctx context.Context, caller identity.Actor, capability, endpointKey string, route gateway.A2ATaskRoute) (string, error) {
	if strings.HasSuffix(route.Endpoint, "/slow-bind") {
		close(b.entered)
		select {
		case <-b.release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	return b.Store.BindA2ATask(ctx, caller, capability, endpointKey, route)
}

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

	store, err := storage.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	operator := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "operator"}}
	caller := identity.Actor{Namespace: operator.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "caller"}}
	bind := taskBindBarrier{Store: store, entered: make(chan struct{}), release: make(chan struct{})}
	svc := gateway.NewService(bind, func(_ context.Context, p identity.Actor) bool { return p == operator })
	client := *provider.Client()
	client.Timeout = startup
	endpoint := &messageEndpoint{capabilityID: "agent", service: svc, upstream: &client}
	handler := ingress.Authenticate(func(context.Context) (identity.Actor, bool) { return caller, true }, func(ctx context.Context, p identity.Actor) error {
		_, err := svc.ResolveA2A(ctx, p, "agent")
		return err
	}, captureMessageData(a2asrv.NewJSONRPCHandler(endpoint)))
	for _, path := range []string{"/stall", "/healthy", "/missing-snapshot", "/slow-bind"} {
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
			if path == "/slow-bind" {
				done := make(chan struct{})
				go func() {
					defer close(done)
					handler.ServeHTTP(w, req)
				}()
				defer func() {
					cancel()
					<-done
				}()
				select {
				case <-bind.entered:
				case <-done:
					t.Fatalf("stream ended before attempting to bind: %s", w.Body)
				case <-ctx.Done():
					t.Fatal("initial task did not reach the bind barrier")
				}
				// Measure from inside the bind, so release is past any startup
				// timer that would erroneously still be armed.
				select {
				case <-time.After(2 * startup):
					close(bind.release)
				case <-ctx.Done():
					t.Fatal("caller deadline expired during the bind hold")
				}
				<-done
			} else {
				handler.ServeHTTP(w, req)
			}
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
			if path == "/slow-bind" {
				var tasks []*a2a.Task
				for line := range strings.SplitSeq(got, "\n") {
					data, ok := strings.CutPrefix(line, "data: ")
					if !ok {
						continue
					}
					var reply struct{ Result a2a.StreamResponse }
					if err := json.Unmarshal([]byte(data), &reply); err != nil {
						t.Fatal(err)
					}
					task, ok := reply.Result.Event.(*a2a.Task)
					if !ok {
						t.Fatalf("expected a task, got %s", data)
					}
					tasks = append(tasks, task)
				}
				if len(tasks) != 2 || tasks[0].ID == "" || tasks[0].ID == "remote" || tasks[0].ID != tasks[1].ID {
					t.Fatalf("expected initial and final tasks to share a gateway handle, got %s", got)
				}
				route, err := svc.ResolveA2ATask(ctx, caller, "agent", string(tasks[0].ID))
				if err != nil || route.UpstreamID != "remote" {
					t.Fatalf("handle did not resolve to the stored task: %+v (%v)", route, err)
				}
			}
		})
	}
}
