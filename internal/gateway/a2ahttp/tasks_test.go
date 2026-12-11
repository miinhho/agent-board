package a2ahttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestTaskLifecycleAcrossGatewayReopen(t *testing.T) {
	const upstreamID = "upstream-task"
	const remoteContext = "task-context"
	const exact = `9007199254741005`
	var calls atomic.Int32
	var canceled atomic.Bool
	var followStarted atomic.Bool
	var idsMu sync.Mutex
	var initialID, followUpID string
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Errorf("unexpected forwarded request: %s", r.URL)
		}
		if r.Header.Get("X-Transport-Fixture") != "task" {
			t.Errorf("A2A task request bypassed the injected transport: %s", r.URL)
		}
		var call struct {
			Method string
			ID     json.RawMessage
			Params struct {
				ID            string
				Tenant        string
				HistoryLength *int
				Metadata      json.RawMessage
				Message       *struct {
					ID        string `json:"messageId"`
					TaskID    string
					ContextID string
					Parts     []struct{ Data json.RawMessage }
				}
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
			t.Errorf("decode forwarded request: %v", err)
			return
		}
		if call.Params.Tenant != "" || len(call.Params.Metadata) != 0 {
			t.Errorf("caller selectors or metadata reached the upstream: %+v", call.Params)
		}
		switch r.URL.Path {
		case "/contextless", "/malformed":
			task := `{"id":"contextless","status":{"state":"TASK_STATE_UNSPECIFIED"}}`
			if r.URL.Path == "/malformed" {
				task = `{"id":"malformed","status":{}}`
			}
			if call.Method == "SendMessage" {
				task = `{"task":` + task + `}`
			} else if call.Method != "GetTask" || call.Params.ID != "contextless" {
				t.Errorf("contextless request did not address the upstream task: %+v", call)
			}
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, call.ID, task)
			return
		case "/", "/cancelable":
		default:
			t.Errorf("unexpected upstream path: %s", r.URL.Path)
		}
		state, taskID, taskContext := "TASK_STATE_INPUT_REQUIRED", upstreamID, remoteContext
		code := 0
		switch call.Method {
		case "SendMessage":
			m := call.Params.Message
			if m == nil || m.ID == "" || m.ID == "client-id" || len(m.Parts) != 1 || string(m.Parts[0].Data) != exact {
				t.Errorf("send content changed: %+v", m)
				return
			}
			idsMu.Lock()
			if m.TaskID != "" {
				if m.TaskID != upstreamID || m.ContextID != remoteContext {
					t.Errorf("follow-up did not use the stored task and context: %+v", m)
				}
				if m.ID == initialID || (followUpID != "" && followUpID != m.ID) {
					t.Errorf("follow-up ID %q must differ from the initial ID %q and match prior follow-up %q", m.ID, initialID, followUpID)
				}
				if followStarted.Swap(true) {
					state = "TASK_STATE_COMPLETED"
				} else {
					state = "TASK_STATE_WORKING"
				}
				followUpID = m.ID
			} else if initialID == "" {
				initialID = m.ID
			}
			idsMu.Unlock()
		case "GetTask", "CancelTask":
			if call.Params.ID != upstreamID {
				t.Errorf("%s requested upstream ID %q", call.Method, call.Params.ID)
			}
			if call.Method == "CancelTask" {
				if r.URL.Path != "/cancelable" || canceled.Swap(true) {
					code = -32002
				}
				state = "TASK_STATE_CANCELED"
			} else if n := call.Params.HistoryLength; n != nil {
				switch *n {
				case 2:
					taskID = "another-upstream-task"
				case 3:
					taskContext = "another-context"
				case 4:
					code = -32001
				case 5:
					state = ""
				}
			}
			if call.Method == "GetTask" && call.Params.HistoryLength == nil && followStarted.Load() {
				state = "TASK_STATE_COMPLETED"
			}
		default:
			t.Errorf("unexpected upstream method: %s", call.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		if code != 0 {
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":%d,"message":"private upstream detail"}}`, call.ID, code)
			return
		}
		task := fmt.Sprintf(`{"id":%q,"contextId":%q,"status":{"state":%q,"message":{"messageId":"update","role":"ROLE_AGENT","taskId":%q,"contextId":"unrelated","referenceTaskIds":[%q,"unrelated"],"parts":[{"data":%s}]}},`+
			`"history":[{"messageId":"older","role":"ROLE_USER","parts":[{"text":"old"}]},{"messageId":"recent","contextId":%q,"role":"ROLE_AGENT","taskId":%q,"parts":[{"data":%s}]}]}`,
			taskID, taskContext, state, upstreamID, upstreamID, exact, taskContext, upstreamID, exact)
		if state == "TASK_STATE_COMPLETED" {
			task = strings.TrimSuffix(task, "}") + `,"artifacts":[{"artifactId":"answer","parts":[{"text":"finished"}]}]}`
		}
		if state == "" {
			task = fmt.Sprintf(`{"id":%q,"contextId":%q}`, taskID, taskContext)
		}
		if call.Method == "SendMessage" {
			task = `{"task":` + task + `}`
		}
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, call.ID, task)
	}))
	t.Cleanup(provider.Close)

	ctx := t.Context()
	db := filepath.Join(t.TempDir(), "gateway.sqlite")
	alice := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	bob := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.User, SubjectID: "bob"}}
	worker := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "alice"}}
	other := identity.Actor{Namespace: "another", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	operator := func(namespace string) identity.Actor {
		return identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "operator"}}
	}
	var svc *gateway.Service
	open := func() *storage.SQLiteStore {
		t.Helper()
		store, err := storage.OpenSQLite(ctx, db)
		must(t, err)
		svc = gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == operator(p.Namespace) })
		return store
	}
	store := open()
	t.Cleanup(func() { must(t, store.Close()) })
	register := func(namespace, providerID, capability, endpoint string) {
		t.Helper()
		must(t, svc.PutUpstream(ctx, operator(namespace), gateway.Upstream{ID: providerID, Protocol: gateway.A2A, Endpoint: endpoint}))
		must(t, svc.PutCapability(ctx, operator(namespace), gateway.Capability{ID: capability, UpstreamID: providerID, Protocol: gateway.A2A, Permission: "agent.send"}))
	}
	register(alice.Namespace, "provider", "agent", provider.URL)
	register(alice.Namespace, "alias-provider", "alias", provider.URL+"/")
	register(other.Namespace, "provider", "agent", provider.URL+"/")
	grant := func(p identity.Actor, allow bool) {
		t.Helper()
		must(t, svc.SetGrant(ctx, operator(p.Namespace), gateway.Grant{Kind: p.Kind, SubjectID: p.SubjectID, Permission: "agent.send"}, allow))
	}
	for _, p := range []identity.Actor{alice, bob, worker, other} {
		grant(p, true)
	}
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		req = req.Clone(req.Context())
		req.Header.Set("X-Transport-Fixture", "task")
		return http.DefaultTransport.RoundTrip(req)
	})
	invoke := func(p identity.Actor, capability, method, params string, wantHTTP, wantCode int) json.RawMessage {
		t.Helper()
		h, err := a2ahttp.NewHandlerWithTransport(svc, capability, func(context.Context) (identity.Actor, bool) { return p, true }, transport)
		must(t, err)
		r := httptest.NewRequest(http.MethodPost, "/agent", strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("A2A-Version", "1.0")
		r.Header.Set("Authorization", "Bearer fixture-only")
		r.Header.Set("Cookie", "session=fixture-only")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != wantHTTP {
			t.Fatalf("%s status %d, want %d: %s", method, w.Code, wantHTTP, w.Body)
		}
		if wantHTTP != http.StatusOK {
			return nil
		}
		var response struct {
			Result json.RawMessage
			Error  struct{ Code int }
		}
		must(t, json.Unmarshal(w.Body.Bytes(), &response))
		if response.Error.Code != wantCode || (wantCode != 0 && response.Result != nil) || strings.Contains(w.Body.String(), "private upstream detail") ||
			strings.Contains(w.Body.String(), upstreamID) || strings.Contains(w.Body.String(), "unrelated") {
			t.Fatalf("%s expected code %d and projected response: %s", method, wantCode, w.Body)
		}
		return response.Result
	}
	type taskReply struct {
		ID        string
		Artifacts []struct{ Parts []struct{ Text string } }
		Status    struct {
			State   string
			Message struct {
				TaskID           string
				ContextID        string
				ReferenceTaskIDs []string
				Parts            []struct{ Data json.RawMessage }
			}
		}
		History []struct {
			ID     string `json:"messageId"`
			TaskID string
		}
	}
	decodeSend := func(raw json.RawMessage) taskReply {
		t.Helper()
		var received struct{ Task taskReply }
		must(t, json.Unmarshal(raw, &received))
		return received.Task
	}
	const message = `"messageId":"client-id","role":"ROLE_USER","parts":[{"data":` + exact + `}]`
	const initial = `{"message":{` + message + `}}`
	created := decodeSend(invoke(alice, "agent", "SendMessage", initial, 200, 0))
	if created.ID == "" || created.Status.State != "TASK_STATE_INPUT_REQUIRED" {
		t.Fatalf("invalid created task: %+v", created)
	}
	if replay := decodeSend(invoke(alice, "agent", "SendMessage", initial, 200, 0)); replay.ID != created.ID {
		t.Fatalf("same upstream task returned a different handle: %+v", replay)
	}
	invoke(bob, "agent", "SendMessage", initial, 200, -32603)
	invoke(other, "agent", "SendMessage", initial, 200, -32603)
	invoke(alice, "alias", "SendMessage", initial, 200, -32603)

	must(t, store.Close())
	store = open()
	get := fmt.Sprintf(`{"id":%q}`, created.ID)
	follow := fmt.Sprintf(`{"message":{%s,"taskId":%q}}`, message, created.ID)
	before := calls.Load()
	for _, p := range []identity.Actor{bob, worker, other} {
		invoke(p, "agent", "GetTask", get, 200, -32001)
		invoke(p, "agent", "CancelTask", get, 200, -32001)
		invoke(p, "agent", "SendMessage", follow, 200, -32001)
	}
	invoke(alice, "alias", "GetTask", get, 200, -32001)
	invoke(alice, "agent", "GetTask", `{"id":"upstream-task"}`, 200, -32001)
	invoke(alice, "agent", "GetTask", fmt.Sprintf(`{"id":%q,"tenant":"another"}`, created.ID), 200, -32602)
	invoke(alice, "agent", "GetTask", fmt.Sprintf(`{"id":%q,"historyLength":-1}`, created.ID), 200, -32602)
	invoke(alice, "agent", "SendMessage", fmt.Sprintf(`{"message":{%s,"taskId":%q,"contextId":"wrong"}}`, message, created.ID), 200, -32602)
	grant(alice, false)
	invoke(alice, "agent", "GetTask", get, 404, 0)
	grant(alice, true)
	register(alice.Namespace, "provider", "agent", provider.URL+"/")
	invoke(alice, "agent", "GetTask", get, 200, -32001)
	if calls.Load() != before {
		t.Fatal("denied lifecycle request reached the upstream")
	}
	invoke(alice, "agent", "SendMessage", initial, 200, -32603)
	register(alice.Namespace, "provider", "agent", provider.URL)

	for _, tc := range []struct {
		params string
		count  int
	}{{get, 2}, {fmt.Sprintf(`{"id":%q,"historyLength":0}`, created.ID), 0}, {fmt.Sprintf(`{"id":%q,"historyLength":1}`, created.ID), 1}} {
		var got taskReply
		must(t, json.Unmarshal(invoke(alice, "agent", "GetTask", tc.params, 200, 0), &got))
		status := got.Status.Message
		if got.ID != created.ID || len(got.History) != tc.count || status.TaskID != created.ID || status.ContextID != remoteContext ||
			len(status.ReferenceTaskIDs) != 1 || status.ReferenceTaskIDs[0] != created.ID ||
			len(status.Parts) != 1 || string(status.Parts[0].Data) != exact {
			t.Fatalf("unexpected projected GetTask: %+v", got)
		}
		if len(got.History) > 0 && (got.History[len(got.History)-1].ID != "recent" || got.History[len(got.History)-1].TaskID != created.ID) {
			t.Fatalf("GetTask history was not recent and projected: %+v", got.History)
		}
	}
	for n, code := range map[int]int{2: -32603, 3: -32603, 4: -32001, 5: -32603} {
		invoke(alice, "agent", "GetTask", fmt.Sprintf(`{"id":%q,"historyLength":%d}`, created.ID, n), 200, code)
	}
	if reply := decodeSend(invoke(alice, "agent", "SendMessage", follow, 200, 0)); reply.ID != created.ID || reply.Status.State != "TASK_STATE_COMPLETED" || len(reply.Artifacts) != 1 || len(reply.Artifacts[0].Parts) != 1 || reply.Artifacts[0].Parts[0].Text != "finished" {
		t.Fatalf("follow-up did not address the persisted task: %+v", reply)
	}
	if retry := decodeSend(invoke(alice, "agent", "SendMessage", follow, 200, 0)); retry.ID != created.ID {
		t.Fatalf("follow-up retry returned another Task: %+v", retry)
	}
	invoke(alice, "agent", "CancelTask", get, 200, -32002)
	register(alice.Namespace, "cancelable", "cancelable", provider.URL+"/cancelable")
	pending := decodeSend(invoke(alice, "cancelable", "SendMessage", initial, 200, 0))
	var canceledTask taskReply
	must(t, json.Unmarshal(invoke(alice, "cancelable", "CancelTask", fmt.Sprintf(`{"id":%q,"metadata":{"private":true}}`, pending.ID), 200, 0), &canceledTask))
	if canceledTask.ID != pending.ID || canceledTask.Status.State != "TASK_STATE_CANCELED" {
		t.Fatalf("invalid CancelTask result: %+v", canceledTask)
	}
	invoke(alice, "cancelable", "CancelTask", fmt.Sprintf(`{"id":%q}`, pending.ID), 200, -32002)

	register(alice.Namespace, "contextless", "contextless", provider.URL+"/contextless")
	contextless := decodeSend(invoke(alice, "contextless", "SendMessage", `{"configuration":{"returnImmediately":true},"message":{`+message+`}}`, 200, 0))
	var fetched taskReply
	must(t, json.Unmarshal(invoke(alice, "contextless", "GetTask", fmt.Sprintf(`{"id":%q}`, contextless.ID), 200, 0), &fetched))
	if contextless.ID == "" || fetched.ID != contextless.ID || fetched.Status.State != "TASK_STATE_UNSPECIFIED" {
		t.Fatalf("valid contextless task was not admitted and queryable: %+v / %+v", contextless, fetched)
	}
	register(alice.Namespace, "malformed", "malformed", provider.URL+"/malformed")
	invoke(alice, "malformed", "SendMessage", initial, 200, -32603)
}
