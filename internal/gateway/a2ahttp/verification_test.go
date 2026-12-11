package a2ahttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	proofMedia = "application/vnd.agent-board.a2a-verification+json"
	proofID    = "e6069fb8-731d-4b17-b1f9-5594df786238"
	proofSend  = `{"message":{"messageId":"` + proofID + `","role":"ROLE_USER","parts":[{"text":"Agent Board route verification"}]},"configuration":{"returnImmediately":true}}`
)

type shiftingA2ARegistry struct {
	gateway.Store
	mu      sync.Mutex
	lookups int
	shiftAt int
	shift   func(context.Context) error
}

func (s *shiftingA2ARegistry) ResolveA2A(ctx context.Context, actor identity.Actor, capability string) (gateway.A2ATarget, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups++
	if s.lookups == s.shiftAt {
		if err := s.shift(ctx); err != nil {
			return gateway.A2ATarget{}, err
		}
	}
	return s.Store.ResolveA2A(ctx, actor, capability)
}

func TestA2AVerificationDispatchFence(t *testing.T) {
	ctx := t.Context()
	op := admin(alice.Namespace)
	var mu sync.Mutex
	calls := make(map[string]int)
	fixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			ID, Method string
			Params     struct {
				ID      string
				Message struct{ Parts []struct{ Text string } }
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		calls[r.URL.Path+":"+request.Method]++
		mu.Unlock()
		if r.Header.Get("A2A-Version") != "1.0" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Errorf("fixture received wrong version or caller credentials")
		}
		const task = `{"id":"provider-task","contextId":"thread","status":{"state":"TASK_STATE_WORKING"}}`
		w.Header().Set("Content-Type", "application/json")
		switch request.Method {
		case "SendMessage":
			if len(request.Params.Message.Parts) == 1 && request.Params.Message.Parts[0].Text == "work" {
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":{"message":{"messageId":"normal-reply","contextId":"normal-context","role":"ROLE_AGENT","parts":[{"text":"ok"}]}}}`, request.ID)
				return
			}
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":{"task":%s}}`, request.ID, task)
		case "GetTask":
			if request.Params.ID != "provider-task" {
				t.Errorf("provider received wrong task ID: %q", request.Params.ID)
			}
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%q,"result":%s}`, request.ID, task)
		default:
			t.Errorf("unexpected upstream method %q", request.Method)
		}
	}))
	t.Cleanup(fixture.Close)
	db, err := storage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.db"))
	must(t, err)
	t.Cleanup(func() { must(t, db.Close()) })
	first := gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: fixture.URL + "/one"}
	repointed := first
	repointed.Endpoint = fixture.URL + "/two"
	store := &shiftingA2ARegistry{Store: db, shift: func(ctx context.Context) error {
		return db.PutUpstream(ctx, op.Namespace, repointed)
	}}
	svc := gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == op })
	must(t, svc.PutUpstream(ctx, op, first))
	allowAgent(t, svc, op)
	grant := gateway.Grant{SubjectID: alice.SubjectID, Kind: alice.Kind, Permission: "send"}
	must(t, svc.SetGrant(ctx, op, grant, true))
	mount := a2ahttp.OperatorMount{Namespace: op.Namespace, CapabilityID: "agent", Fixture: gateway.A2ATarget{UpstreamID: first.ID, Endpoint: first.Endpoint}}
	verification := a2ahttp.NewVerification(map[string]a2ahttp.OperatorMount{"/Exact": mount})
	rows, err := verification.Index(ctx, svc, op)
	must(t, err)
	if len(rows) != 1 || !rows[0].Eligible {
		t.Fatalf("fixture not properly configured: %+v", rows)
	}
	resolver := func(ctx context.Context) (identity.Actor, bool) {
		actor, ok := ctx.Value(proofActorKey{}).(identity.Actor)
		return actor, ok
	}
	handler, err := verification.RouteHandler(svc, "/Exact", mount.CapabilityID, resolver, fixture.Client().Transport, nil)
	must(t, err)
	legacy, err := a2ahttp.NewHandlerWithTransport(svc, "agent", resolver, fixture.Client().Transport)
	must(t, err)
	serve := func(h http.Handler) *httptest.Server {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Header.Get("Authorization") {
			case "Bearer operator":
				r = r.WithContext(context.WithValue(r.Context(), proofActorKey{}, op))
			case "Bearer alice":
				r = r.WithContext(context.WithValue(r.Context(), proofActorKey{}, alice))
			}
			h.ServeHTTP(w, r)
		}))
		t.Cleanup(server.Close)
		return server
	}
	edge, oldEdge := serve(handler), serve(legacy)
	frame := func(method, params string) string {
		return fmt.Sprintf(`{"verification":1,"tag":%q,"request":{"jsonrpc":"2.0","id":%q,"method":%q,"params":%s}}`, rows[0].Tag, proofID, method, params)
	}
	type rpcReply struct {
		ID     string
		Result json.RawMessage
		Error  *struct{ Code int }
	}
	perform := func(server *httptest.Server, credential, path, media, body string, status int, versions ...string) rpcReply {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, strings.NewReader(body))
		must(t, err)
		r.Header.Set("Authorization", "Bearer "+credential)
		r.Header.Set("Cookie", "not-for-the-upstream=1")
		r.Header.Set("Content-Type", media)
		for _, v := range versions {
			r.Header.Add("A2A-Version", v)
		}
		res, err := server.Client().Do(r)
		must(t, err)
		defer func() { _ = res.Body.Close() }()
		data, err := io.ReadAll(res.Body)
		must(t, err)
		if res.StatusCode != status {
			t.Fatalf("HTTP status %d, want %d: %s", res.StatusCode, status, data)
		}
		var reply rpcReply
		if status == 200 {
			must(t, json.Unmarshal(data, &reply))
		}
		return reply
	}
	assertCounts := func(sends, reads int) {
		t.Helper()
		mu.Lock()
		expected := make(map[string]int, 2)
		if sends > 0 {
			expected["/one:SendMessage"] = sends
		}
		if reads > 0 {
			expected["/one:GetTask"] = reads
		}
		defer mu.Unlock()
		if !maps.Equal(calls, expected) {
			t.Fatalf("want %d sends and %d reads at the original fixture only, got %v", sends, reads, calls)
		}
	}
	send := frame("SendMessage", proofSend)
	for _, media := range []string{proofMedia, "application/json"} {
		reply := perform(oldEdge, "operator", "/Exact", media, send, 200, "1.0")
		if reply.Error == nil || reply.Error.Code != -32600 || reply.Result != nil {
			t.Fatalf("old handler did not reject a non-RPC frame: %+v", reply)
		}
	}
	perform(edge, "invalid", "/Exact", proofMedia, send, 401, "1.0")
	perform(edge, "alice", "/Exact", proofMedia, send, 404, "1.0")
	perform(edge, "operator", "/%45xact", proofMedia, send, 400, "1.0")
	perform(edge, "operator", "/Exact", proofMedia, frame("CancelTask", `{"id":"local"}`), 400, "1.0")
	perform(edge, "operator", "/Exact", proofMedia, strings.ReplaceAll(send, "route verification", "arbitrary text"), 400, "1.0")
	for _, versions := range [][]string{nil, {"1.1"}, {"1.0", "1.0"}} {
		reply := perform(edge, "operator", "/Exact", proofMedia, send, 200, versions...)
		if reply.ID != proofID || reply.Error == nil || reply.Error.Code != -32009 || reply.Result != nil {
			t.Fatalf("frame bypassed version checks or lost correlation: %+v", reply)
		}
	}
	assertCounts(0, 0)

	// Repoint the same upstream ID strictly between the edge grant check and
	// final authorized send resolution, without changing the frame or listener.
	store.mu.Lock()
	store.shiftAt = store.lookups + 2
	store.mu.Unlock()
	if reply := perform(edge, "operator", "/Exact", proofMedia, send, 200, "1.0"); reply.ID != proofID || reply.Error == nil || reply.Error.Code != -32004 {
		t.Fatalf("repointed destination did not fail closed: %+v", reply)
	}
	assertCounts(0, 0)
	must(t, svc.PutUpstream(ctx, op, first))

	var created struct{ Task struct{ ID string } }
	for _, v := range []string{"1.0", "1.0.0"} {
		reply := perform(edge, "operator", "/Exact", proofMedia, send, 200, v)
		if reply.ID != proofID || reply.Error != nil {
			t.Fatalf("version %s failed: %+v", v, reply)
		}
		must(t, json.Unmarshal(reply.Result, &created))
		if created.Task.ID == "" || created.Task.ID == "provider-task" {
			t.Fatalf("SendMessage did not produce a local handle: %+v", created)
		}
	}
	get := frame("GetTask", fmt.Sprintf(`{"id":%q}`, created.Task.ID))
	reply := perform(edge, "operator", "/Exact?a2a-version=1.0", proofMedia, get, 200)
	var observed struct{ ID string }
	must(t, json.Unmarshal(reply.Result, &observed))
	if reply.ID != proofID || observed.ID != created.Task.ID {
		t.Fatalf("GetTask was not correlated to the returned local handle: %+v / %+v", reply, observed)
	}
	grant = gateway.Grant{SubjectID: op.SubjectID, Kind: op.Kind, Permission: "send"}
	must(t, svc.SetGrant(ctx, op, grant, false))
	perform(edge, "operator", "/Exact", proofMedia, get, 404, "1.0")
	must(t, svc.SetGrant(ctx, op, grant, true))
	must(t, svc.PutUpstream(ctx, op, repointed))
	if reply := perform(edge, "operator", "/Exact", proofMedia, get, 200, "1.0"); reply.Error == nil || reply.Error.Code != -32001 {
		t.Fatalf("repointed task did not preserve opaque denial: %+v", reply)
	}
	assertCounts(2, 1)
	must(t, svc.PutUpstream(ctx, op, first))
	ordinary := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"method":"SendMessage","params":%s}`, proofID, sendParams)
	if reply := perform(edge, "alice", "/Exact", "application/json", ordinary, 200, "1.0"); reply.Error != nil || !strings.Contains(string(reply.Result), `"normal-reply"`) {
		t.Fatalf("ordinary non-operator send was changed: %+v", reply)
	}
	assertCounts(3, 1)
}

type proofActorKey struct{}
