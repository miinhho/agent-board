package a2ahttp_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

var alice = identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}

func admin(namespace string) identity.Actor {
	return identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "operator"}}
}
func registry(t *testing.T) *gateway.Service {
	t.Helper()
	db, err := storage.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.db"))
	must(t, err)
	t.Cleanup(func() { must(t, db.Close()) })
	return gateway.NewService(db, func(_ context.Context, p identity.Actor) bool { return p == admin(p.Namespace) })
}
func allowAgent(t *testing.T, s *gateway.Service, p identity.Actor) {
	t.Helper()
	op := admin(p.Namespace)
	must(t, s.PutCapability(t.Context(), op, gateway.Capability{ID: "agent", UpstreamID: "provider", Protocol: gateway.A2A, Permission: "send"}))
	must(t, s.SetGrant(t.Context(), op, gateway.Grant{SubjectID: p.SubjectID, Kind: p.Kind, Permission: "send"}, true))
}
func principal(p identity.Actor) gateway.PrincipalResolver {
	return func(context.Context) (identity.Actor, bool) { return p, true }
}
func rpc(ctx context.Context, endpoint, method, params string) (*http.Response, error) {
	r, err := http.NewRequestWithContext(ctx, "POST", endpoint, strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":42,"method":%q,"params":%s}`, method, params)))
	if err != nil {
		return nil, err
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("A2A-Version", "1.0")
	r.Header.Set("Accept", "application/json, text/event-stream")
	return http.DefaultClient.Do(r)
}
func invokeRPC(t *testing.T, endpoint, method, params string, code int) json.RawMessage {
	t.Helper()
	resp, err := rpc(t.Context(), endpoint, method, params)
	must(t, err)
	defer func() { _ = resp.Body.Close() }()
	var reply struct {
		Result json.RawMessage
		Error  *struct{ Code int }
	}
	must(t, json.NewDecoder(resp.Body).Decode(&reply))
	if resp.StatusCode != 200 || code == 0 && (reply.Error != nil || reply.Result == nil) || code != 0 && (reply.Error == nil || reply.Error.Code != code || reply.Result != nil) {
		t.Fatalf("%s expected exclusive result/error %d: %+v", method, code, reply)
	}
	return reply.Result
}

const sendParams = `{"message":{"role":"ROLE_USER","messageId":"local-message","parts":[{"text":"work"}]}}`

// The upstream uses the SDK JSON-RPC handlers, not a Gateway adapter.
type eventProvider struct {
	a2asrv.RequestHandler
	task         a2a.Task
	subscribed   chan a2a.TaskID
	disconnected chan struct{}
	created      chan *a2a.PushConfig
	deleted      chan *a2a.DeleteTaskPushConfigRequest
	complete     chan struct{}
}

func (p *eventProvider) SendStreamingMessage(ctx context.Context, r *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		if r.Message.ID == "local-message" || r.Message.TaskID != "" {
			yield(nil, a2a.ErrInvalidParams)
			return
		}
		if !yield(&p.task, nil) {
			return
		}
		if !yield(a2a.NewArtifactEvent(&p.task, a2a.NewTextPart("answer")), nil) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-p.complete:
		}
		if !yield(a2a.NewStatusUpdateEvent(&p.task, a2a.TaskStateCompleted, nil), nil) {
			return
		}
		final := p.task
		final.Status.State = a2a.TaskStateCompleted
		final.Artifacts = []*a2a.Artifact{{ID: "final", Parts: a2a.ContentParts{a2a.NewTextPart("final answer")}}}
		yield(&final, nil)
	}
}
func (p *eventProvider) SubscribeToTask(ctx context.Context, r *a2a.SubscribeToTaskRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		p.subscribed <- r.ID
		defer close(p.disconnected)
		if r.ID != p.task.ID {
			yield(nil, a2a.ErrTaskNotFound)
			return
		}
		if yield(&p.task, nil) {
			<-ctx.Done()
		}
	}
}
func (p *eventProvider) CreateTaskPushConfig(_ context.Context, r *a2a.PushConfig) (*a2a.PushConfig, error) {
	p.created <- r
	return r, nil
}
func (p *eventProvider) DeleteTaskPushConfig(_ context.Context, r *a2a.DeleteTaskPushConfigRequest) error {
	p.deleted <- r
	return nil
}
func nextEvent(t *testing.T, s *bufio.Scanner) a2a.Event {
	t.Helper()
	for s.Scan() {
		if b, ok := bytes.CutPrefix(s.Bytes(), []byte("data: ")); ok {
			var res struct{ Result a2a.StreamResponse }
			must(t, json.Unmarshal(b, &res))
			if res.Result.Event == nil {
				t.Fatalf("missing event: %s", b)
			}
			return res.Result.Event
		}
	}
	t.Fatalf("missing event: %v", s.Err())
	return nil
}

func TestDiscoveredAgentStreamSubscriptionAndPush(t *testing.T) {
	ctx := t.Context()
	svc := registry(t)
	p := &eventProvider{task: a2a.Task{ID: "private-remote-task", ContextID: "context", Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}, subscribed: make(chan a2a.TaskID, 2), disconnected: make(chan struct{}), created: make(chan *a2a.PushConfig, 2), deleted: make(chan *a2a.DeleteTaskPushConfigRequest, 2)}
	p.complete = make(chan struct{})
	providerMux := http.NewServeMux()
	up := httptest.NewServer(providerMux)
	t.Cleanup(up.Close)
	endpoint := up.URL + "/rpc"
	providerMux.Handle("/rpc", a2asrv.NewJSONRPCHandler(p))
	card := &a2a.AgentCard{Name: "Fixture", Version: "1", SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(endpoint, a2a.TransportProtocolJSONRPC)}, Capabilities: a2a.AgentCapabilities{Streaming: true, PushNotifications: true}, Description: "Protocol fixture", DefaultInputModes: []string{"text/plain"}, DefaultOutputModes: []string{"text/plain"}, Skills: []a2a.AgentSkill{}}
	providerMux.Handle("/.well-known/agent-card.json", a2asrv.NewStaticAgentCardHandler(card))
	targets := gateway.CardTargets{alice.Namespace: {"provider": {
		CardURL: up.URL + "/.well-known/agent-card.json", ApprovedEndpoints: []string{endpoint}, RequireStreaming: true, RequirePush: true,
	}}}
	_, err := gateway.NewCardRegistrar(svc, targets, &http.Transport{}).RegisterA2ACard(ctx, admin(alice.Namespace), "provider")
	must(t, err)
	allowAgent(t, svc, alice)
	other := alice
	other.Namespace = "other"
	must(t, svc.PutUpstream(ctx, admin(other.Namespace), gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: endpoint}))
	allowAgent(t, svc, other)
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	var redirects, received atomic.Int32
	redirect := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirects.Add(1) }))
	t.Cleanup(redirect.Close)
	var redirectMode atomic.Bool
	delivery := make(chan a2a.TaskID, 1)
	dest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		if redirectMode.Load() {
			http.Redirect(w, r, redirect.URL, http.StatusTemporaryRedirect)
			return
		}
		if r.Header.Get("Authorization") != "Bearer fixture-destination" || r.Header.Get("X-A2A-Notification-Token") != "client-token" {
			t.Error("missing configured receiver authentication or notification token")
		}
		var n a2a.StreamResponse
		if err := json.NewDecoder(r.Body).Decode(&n); err != nil {
			t.Error(err)
			return
		}
		delivery <- n.TaskInfo().TaskID
		w.WriteHeader(204)
	}))
	t.Cleanup(dest.Close)
	policy := a2ahttp.PushPolicy{RelayURL: srv.URL + "/relay", Destinations: []a2ahttp.PushDestination{{PushScope: a2ahttp.PushScope{Namespace: alice.Namespace, Capability: "agent", Upstream: endpoint, URL: dest.URL}, Bearer: "fixture-destination"}}}
	var revoked atomic.Bool
	relay, err := a2ahttp.NewPushRelay(svc, policy, nil, func(owner identity.Actor) bool {
		return owner == alice && !revoked.Load()
	})
	must(t, err)
	mux.Handle(relay.Path(), relay)
	for _, actor := range []identity.Actor{alice, other} {
		h, err := relay.Handler("agent", principal(actor), nil)
		must(t, err)
		mux.Handle("/"+actor.Namespace, h)
	}
	local := srv.URL + "/namespace"
	denied := srv.URL + "/other"
	resp, err := rpc(ctx, local, "SendStreamingMessage", sendParams)
	must(t, err)
	defer func() { _ = resp.Body.Close() }()
	scanner := bufio.NewScanner(resp.Body)
	task := nextEvent(t, scanner).(*a2a.Task)
	if task.ID == "" || task.ID == p.task.ID || task.Status.State != a2a.TaskStateWorking {
		t.Fatal("stream did not open with local working task")
	}
	artifact := nextEvent(t, scanner).(*a2a.TaskArtifactUpdateEvent)
	if artifact.TaskID != task.ID || len(artifact.Artifact.Parts) != 1 || artifact.Artifact.Parts[0].Content != a2a.Text("answer") {
		t.Fatalf("unexpected artifact: %+v", artifact)
	}
	id := fmt.Sprintf(`{"id":%q}`, task.ID)
	invokeRPC(t, denied, "SubscribeToTask", id, -32001)
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	sub, err := rpc(subCtx, local, "SubscribeToTask", id)
	must(t, err)
	if nextEvent(t, bufio.NewScanner(sub.Body)).TaskInfo().TaskID != task.ID {
		t.Fatal("subscription exposed foreign ID")
	}
	cancel()
	must(t, sub.Body.Close())
	if <-p.subscribed != p.task.ID {
		t.Fatal("subscription did not translate local ID")
	}
	select {
	case <-p.disconnected:
	case <-time.After(2 * time.Second):
		t.Fatal("stream did not release the provider subscription on disconnect")
	}
	if len(p.subscribed) != 0 {
		t.Fatal("unauthorized subscription reached provider")
	}
	const create = "CreateTaskPushNotificationConfig"
	params := fmt.Sprintf(`{"id":"updates","taskId":%q,"url":%q,"token":"client-token"}`, task.ID, dest.URL)
	invokeRPC(t, denied, create, params, -32001)
	invokeRPC(t, local, create, strings.Replace(params, dest.URL, redirect.URL, 1), -32602)
	invokeRPC(t, local, create, strings.TrimSuffix(params, "}")+`,"authentication":{"scheme":"Bearer","credentials":"caller-supplied"}}`, -32602)
	raw := invokeRPC(t, local, create, params, 0)
	var config a2a.PushConfig
	must(t, json.Unmarshal(raw, &config))
	if config.TaskID != task.ID || config.URL != dest.URL || config.ID != "updates" || config.Auth.Credentials != "" {
		t.Fatalf("unexpected public config: %s", raw)
	}
	remote := <-p.created
	if len(p.created) != 0 || remote.URL != policy.RelayURL || remote.TaskID != p.task.ID || remote.ID == config.ID || remote.Token != "" || remote.Auth == nil || remote.Auth.Credentials == "" || remote.Auth.Credentials == "fixture-destination" {
		t.Fatal("provider did not receive isolated relay coordinates")
	}
	lookup := fmt.Sprintf(`{"taskId":%q,"id":"updates"}`, task.ID)
	for _, method := range []string{"GetTaskPushNotificationConfig", "ListTaskPushNotificationConfigs", "DeleteTaskPushNotificationConfig"} {
		invokeRPC(t, denied, method, lookup, -32001)
	}
	for _, method := range []string{"GetTaskPushNotificationConfig", "ListTaskPushNotificationConfigs"} {
		raw := invokeRPC(t, local, method, lookup, 0)
		if !bytes.Contains(raw, []byte(dest.URL)) || bytes.Contains(raw, []byte(remote.Auth.Credentials)) {
			t.Fatal("missing registration or exposed provider credential")
		}
	}
	notify := func(secret string, id a2a.TaskID, want int) {
		t.Helper()
		body, err := json.Marshal(a2a.StreamResponse{Event: a2a.NewStatusUpdateEvent(a2a.TaskInfo{TaskID: id, ContextID: p.task.ContextID}, a2a.TaskStateWorking, nil)})
		must(t, err)
		r, err := http.NewRequestWithContext(ctx, "POST", remote.URL, bytes.NewReader(body))
		must(t, err)
		r.Header.Set("Authorization", "Bearer "+secret)
		res, err := http.DefaultClient.Do(r)
		must(t, err)
		must(t, res.Body.Close())
		if res.StatusCode != want {
			t.Fatalf("callback status %d, want %d", res.StatusCode, want)
		}
	}
	notify("incorrect", p.task.ID, 401)
	notify(remote.Auth.Credentials, "other-task", 400)
	revoked.Store(true)
	notify(remote.Auth.Credentials, p.task.ID, 401)
	revoked.Store(false)
	notify(remote.Auth.Credentials, p.task.ID, 204)
	if <-delivery != task.ID {
		t.Fatal("callback did not map task ID")
	}
	redirectMode.Store(true)
	notify(remote.Auth.Credentials, p.task.ID, 502)
	if redirects.Load() != 0 {
		t.Fatal("followed unapproved redirect")
	}
	grant := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "send"}
	whileReading := func(change func()) {
		t.Helper()
		body, err := json.Marshal(a2a.StreamResponse{Event: a2a.NewStatusUpdateEvent(&p.task, a2a.TaskStateWorking, nil)})
		must(t, err)
		reader := bytes.NewReader(body)
		req := httptest.NewRequest(http.MethodPost, relay.Path(), readFunc(func(p []byte) (int, error) {
			if reader.Len() == len(body) {
				change()
			}
			return reader.Read(p)
		}))
		req.Header.Set("Authorization", "Bearer "+remote.Auth.Credentials)
		w := httptest.NewRecorder()
		relay.ServeHTTP(w, req)
		if reader.Len() != 0 || w.Code != http.StatusUnauthorized {
			t.Fatalf("callback after authority changed: unread=%d status=%d", reader.Len(), w.Code)
		}
	}
	whileReading(func() { revoked.Store(true) })
	revoked.Store(false)
	whileReading(func() { must(t, svc.SetGrant(ctx, admin(alice.Namespace), grant, false)) })
	must(t, svc.SetGrant(ctx, admin(alice.Namespace), grant, true))
	must(t, svc.SetGrant(ctx, admin(alice.Namespace), grant, false))
	notify(remote.Auth.Credentials, p.task.ID, 401)
	must(t, svc.SetGrant(ctx, admin(alice.Namespace), grant, true))
	whileReading(func() { invokeRPC(t, local, "DeleteTaskPushNotificationConfig", lookup, 0) })
	if d := <-p.deleted; d.ID != remote.ID || d.TaskID != p.task.ID {
		t.Fatal("deleted wrong provider config")
	}
	notify(remote.Auth.Credentials, p.task.ID, 401)
	invokeRPC(t, local, "GetTaskPushNotificationConfig", lookup, -32001)
	if received.Load() != 2 {
		t.Fatalf("unexpected callback count %d", received.Load())
	}
	close(p.complete)
	status := nextEvent(t, scanner).(*a2a.TaskStatusUpdateEvent)
	if status.TaskID != task.ID || status.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("unexpected status: %+v", status)
	}
	final := nextEvent(t, scanner).(*a2a.Task)
	if final.ID != task.ID || final.ContextID != task.ContextID || final.Status.State != a2a.TaskStateCompleted || len(final.Artifacts) != 1 || len(final.Artifacts[0].Parts) != 1 || final.Artifacts[0].Parts[0].Content != a2a.Text("final answer") {
		t.Fatalf("wrong projected final snapshot: %+v", final)
	}
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data:") {
			t.Fatal("data after terminal event")
		}
	}
	must(t, scanner.Err())
}

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

func TestRejectInvalidReplyMessages(t *testing.T) {
	svc := registry(t)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var call struct{ ID string }
		if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
			t.Error(err)
			return
		}
		path := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
		m := `{"contextId":"context","messageId":"reply","role":"ROLE_AGENT","parts":[{"text":"ok"}]}`
		switch path[1] {
		case "context":
			m = strings.Replace(m, `"contextId":"context",`, "", 1)
		case "id":
			m = strings.Replace(m, `"messageId":"reply",`, "", 1)
		case "role":
			m = strings.Replace(m, `"role":"ROLE_AGENT",`, "", 1)
		case "unknown":
			m = strings.Replace(m, "ROLE_AGENT", "ROLE_UNKNOWN", 1)
		case "user":
			m = strings.Replace(m, "ROLE_AGENT", "ROLE_USER", 1)
		}
		result := `{"message":` + m + `}`
		switch path[0] {
		case "history":
			result = `{"task":{"id":"remote","status":{"state":"TASK_STATE_COMPLETED"},"history":[` + m + `]}}`
		case "status":
			result = `{"task":{"id":"remote","status":{"state":"TASK_STATE_COMPLETED","message":` + m + `}}}`
		}
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":%s}`, call.ID, result)
	}))
	t.Cleanup(provider.Close)
	h, err := a2ahttp.NewHandler(svc, "agent", principal(alice))
	must(t, err)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	for _, kind := range []string{"message", "status", "history"} {
		fields := []string{"id", "role", "unknown", "context"}
		if kind == "message" {
			fields = append(fields, "user")
		}
		for _, field := range fields {
			t.Run(kind+"/"+field, func(t *testing.T) {
				must(t, svc.PutUpstream(t.Context(), admin(alice.Namespace), gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + "/" + kind + "/" + field}))
				allowAgent(t, svc, alice)
				invokeRPC(t, srv.URL, "SendMessage", sendParams, -32603)
			})
		}
	}
}

func TestA2AVersionAdmission(t *testing.T) {
	svc := registry(t)
	var dispatches atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dispatches.Add(1)
		var req struct{ ID string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":{"message":{"contextId":"context","messageId":"reply","role":"ROLE_AGENT","parts":[{"text":"ok"}]}}}`, req.ID)
	}))
	t.Cleanup(provider.Close)
	must(t, svc.PutUpstream(t.Context(), admin(alice.Namespace), gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL}))
	allowAgent(t, svc, alice)
	handler, err := a2ahttp.NewHandler(svc, "agent", principal(alice))
	must(t, err)

	for _, tc := range []struct {
		name, query, id string
		header          []string
		allowed         bool
	}{
		{name: "missing", id: `"caller"`},
		{name: "empty", header: []string{""}, query: "?A2A-Version=1.0", id: "9007199254740993"},
		{name: "old", header: []string{"0.3"}, id: "42"},
		{name: "future", header: []string{"1.1"}, query: "?A2A-Version=1.0", id: "null"},
		{name: "patch", header: []string{"1.0.0"}, id: `"caller"`, allowed: true},
		{name: "duplicate", header: []string{"1.0", "1.0"}, id: `"caller"`},
		{name: "current", header: []string{"1.0"}, query: "?A2A-Version=0.3&a2a-version=1.1", id: "42", allowed: true},
		{name: "query fallback", query: "?a2a-version=1.0", id: `"caller"`, allowed: true},
		{name: "duplicate query", query: "?a2a-version=1.0&a2a-version=1.0", id: `"caller"`},
		{name: "mixed duplicate query", query: "?a2a-version=1.0&A2A-Version=1.1", id: `"caller"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/agent"+tc.query, strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":"SendMessage","params":%s}`, tc.id, sendParams)))
			for _, v := range tc.header {
				r.Header.Add("A2A-Version", v)
			}
			w := httptest.NewRecorder()
			before := dispatches.Load()
			handler.ServeHTTP(w, r)
			var reply struct {
				JSONRPC string
				ID      json.RawMessage
				Result  json.RawMessage
				Error   *struct{ Code int }
			}
			must(t, json.Unmarshal(w.Body.Bytes(), &reply))
			if w.Code != http.StatusOK || reply.JSONRPC != "2.0" || string(reply.ID) != tc.id {
				t.Fatalf("wrong response: HTTP %d %s", w.Code, w.Body)
			}
			if tc.allowed {
				if dispatches.Load() != before+1 || reply.Error != nil || reply.Result == nil {
					t.Fatalf("current version was not dispatched: %s", w.Body)
				}
			} else if dispatches.Load() != before || reply.Error == nil || reply.Error.Code != -32009 || reply.Result != nil {
				t.Fatalf("unsupported version was not rejected before dispatch: %s", w.Body)
			}
		})
	}

	const envelope = `{"jsonrpc":"2.0","id":"caller","method":"SendMessage","params":` + sendParams + `}`
	const ceiling = 4 << 20
	for _, tc := range []struct {
		name, body, id string
		code           int
	}{
		{"at limit", envelope + strings.Repeat(" ", ceiling-len(envelope)), `"caller"`, -32009},
		{"excess whitespace", envelope + strings.Repeat(" ", ceiling-len(envelope)+1), "null", -32700},
		{"oversized object", envelope[:len(envelope)-1] + `,"padding":"` + strings.Repeat("x", ceiling) + `"}`, "null", -32700},
		{"trailing value", envelope + ` {}`, "null", -32700},
		{"invalid envelope", `{"jsonrpc":"1.0","id":"caller","method":"SendMessage"}`, `"caller"`, -32600},
		{"overflow ID", `{"jsonrpc":"2.0","id":1e400,"method":"SendMessage"}`, "null", -32602},
		{"overflow ID then trailing value", `{"jsonrpc":"2.0","id":1e400,"method":"SendMessage"} {}`, "null", -32602},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/agent", io.NopCloser(strings.NewReader(tc.body)))
			r.Header.Set("A2A-Version", "0.3")
			w := httptest.NewRecorder()
			before := dispatches.Load()
			handler.ServeHTTP(w, r)
			var reply struct {
				ID    json.RawMessage
				Error struct{ Code int }
			}
			must(t, json.Unmarshal(w.Body.Bytes(), &reply))
			if w.Code != http.StatusOK || string(reply.ID) != tc.id || reply.Error.Code != tc.code || dispatches.Load() != before {
				t.Fatalf("unexpected response: HTTP %d %s", w.Code, w.Body)
			}
		})
	}

	h, err := a2ahttp.NewHandler(svc, "agent", func(context.Context) (identity.Actor, bool) { return identity.Actor{}, false })
	must(t, err)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/agent", strings.NewReader(`{"jsonrpc":"2.0","id":42,"method":"SendMessage","params":`+sendParams+`}`)))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated version probe returned HTTP %d: %s", w.Code, w.Body)
	}
}

func TestUnsupportedContentFromProvider(t *testing.T) {
	svc := registry(t)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ ID string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		reply := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"error":{"code":-32005,"message":"private message","data":{"endpoint":"private endpoint"}}}`, req.ID)
		if r.URL.Path == "/sse" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, "data: %s\n\n", reply)
		} else {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, reply)
		}
	}))
	t.Cleanup(provider.Close)
	h, err := a2ahttp.NewHandler(svc, "agent", principal(alice))
	must(t, err)
	for _, tc := range []struct{ name, method, path string }{
		{"unary", "SendMessage", "/json"},
		{"stream JSON", "SendStreamingMessage", "/json"},
		{"stream SSE", "SendStreamingMessage", "/sse"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			must(t, svc.PutUpstream(t.Context(), admin(alice.Namespace), gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + tc.path}))
			allowAgent(t, svc, alice)
			r := httptest.NewRequest(http.MethodPost, "/agent", strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":42,"method":%q,"params":%s}`, tc.method, sendParams)))
			r.Header.Set("A2A-Version", "1.0")
			accept := "application/json"
			if tc.path == "/sse" {
				accept = "text/event-stream"
			}
			r.Header.Set("Accept", accept)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			var reply struct {
				ID     int
				Result json.RawMessage
				Error  struct{ Code int }
			}
			body := w.Body.Bytes()
			if tc.path == "/sse" {
				body = nil
				for line := range bytes.SplitSeq(w.Body.Bytes(), []byte("\n")) {
					if data, ok := bytes.CutPrefix(line, []byte("data: ")); ok {
						body = data
						break
					}
				}
				if body == nil || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream") {
					t.Fatalf("expected an SSE error event: %s", w.Body)
				}
			}
			must(t, json.Unmarshal(body, &reply))
			if w.Code != http.StatusOK || reply.ID != 42 || reply.Error.Code != -32005 || reply.Result != nil || strings.Contains(w.Body.String(), "private") {
				t.Fatalf("incorrect public error: HTTP %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestBlockingSendCancellation(t *testing.T) {
	svc := registry(t)
	polled := make(chan struct{})
	stopped := make(chan struct{})
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var c struct {
			ID, Method string
			Params     struct{ Message struct{ TaskID string } }
		}
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			t.Error(err)
			return
		}
		if c.Method == "GetTask" {
			close(polled)
			<-r.Context().Done()
			close(stopped)
			return
		}
		state := "TASK_STATE_AUTH_REQUIRED"
		if c.Params.Message.TaskID != "" {
			state = "TASK_STATE_WORKING"
		}
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":{"task":{"id":"upstream","status":{"state":%q}}}}`, c.ID, state)
	}))
	t.Cleanup(provider.Close)
	must(t, svc.PutUpstream(t.Context(), admin(alice.Namespace), gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL}))
	allowAgent(t, svc, alice)
	h, err := a2ahttp.NewHandler(svc, "agent", principal(alice))
	must(t, err)
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	raw := invokeRPC(t, srv.URL, "SendMessage", sendParams, 0)
	var first struct{ Task a2a.Task }
	must(t, json.Unmarshal(raw, &first))
	if first.Task.Status.State != a2a.TaskStateAuthRequired {
		t.Fatal("blocking send did not return interrupted task")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		r, err := rpc(ctx, srv.URL, "SendMessage", strings.Replace(sendParams, `"messageId":`, fmt.Sprintf(`"taskId":%q,"messageId":`, first.Task.ID), 1))
		if r != nil {
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
		}
		finished <- err
	}()
	select {
	case <-polled:
	case <-time.After(2 * time.Second):
		t.Fatal("follow-up did not poll")
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("provider poll remained active after disconnect")
	}
	if err := <-finished; !errors.Is(err, context.Canceled) {
		t.Errorf("request error = %v, want canceled", err)
	}
}
