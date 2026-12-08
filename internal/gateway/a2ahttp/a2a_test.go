package a2ahttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type principalKey struct{}

func TestSendMessageScopesForwardingAndRevocation(t *testing.T) {
	type upstreamCall struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}
	calls := make(chan upstreamCall, 16)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("A2A-Version") != "1.0" {
			t.Errorf("upstream version = %q, want 1.0", r.Header.Get("A2A-Version"))
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/provider", http.StatusTemporaryRedirect)
			return
		}
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("X-Tenant") != "" {
			t.Errorf("unexpected upstream URL or caller authority: %s", r.URL)
		}
		var call upstreamCall
		if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
			t.Errorf("decode upstream call: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if code, ok := map[string]int{"/invalid": -32602, "/unsupported": -32004}[r.URL.Path]; ok {
			if r.URL.Path == "/invalid" {
				w.WriteHeader(http.StatusBadRequest)
			}
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"error":{"code":%d,"message":"private upstream detail"}}`, call.ID, code)
			return
		}
		select {
		case calls <- call:
		default:
			t.Error("too many upstream calls")
		}
		if r.URL.Path != "/provider" && r.URL.Path != "/task" {
			t.Errorf("unexpected upstream URL: %s", r.URL)
		}
		result := `{"message":{"messageId":"reply","role":"ROLE_AGENT","parts":[{"text":"received"},{"data":{"id":9007199254740999,"magnitude":1e400}}]}}`
		if r.URL.Path == "/task" {
			result = `{"task":{"id":"task","contextId":"context","status":{"state":"TASK_STATE_COMPLETED","message":{"parts":[{"data":9007199254741001}]}},"history":[{"parts":[{"data":9007199254741003}]}],"artifacts":[{"artifactId":"artifact","parts":[{"data":{"id":9007199254741005,"magnitude":1e400}}]}]}}`
		}
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, call.ID, result)
	}))
	t.Cleanup(provider.Close)

	ctx := t.Context()
	operator := identity.Principal{TenantID: "tenant", SubjectID: "operator", Kind: identity.Workload}
	alice := identity.Principal{TenantID: "tenant", SubjectID: "alice", Kind: identity.User}
	bob := identity.Principal{TenantID: "tenant", SubjectID: "bob", Kind: identity.User}
	otherTenant := identity.Principal{TenantID: "other", SubjectID: "alice", Kind: identity.User}
	store, err := gateway.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	svc := gateway.NewService(store, func(p identity.Principal) bool { return p == operator })
	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + "/provider"}))
	must(t, svc.PutCapability(ctx, operator, gateway.Capability{ID: "agent", UpstreamID: "provider", Protocol: gateway.A2A, Permission: "agent.send"}))
	grant := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "agent.send"}
	must(t, svc.SetGrant(ctx, operator, grant, true))
	h, err := a2ahttp.NewHandler(svc, "agent", func(ctx context.Context) (identity.Principal, bool) {
		p, ok := ctx.Value(principalKey{}).(identity.Principal)
		return p, ok
	}, a2ahttp.NewForwarder(svc))
	must(t, err)

	const message = `"message":{"messageId":"caller-id","role":"ROLE_USER","parts":[{"text":"hello","metadata":{"ignored":true}},{"data":{"ids":[9007199254740993,9007199254740997]}}],"metadata":{"ignored":true},"extensions":["urn:ignored"]}`
	const params = `{` + message + `,"metadata":{"ignored":true}}`
	invoke := func(p identity.Principal, method, params string, status, rpcCode int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/a2a", strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer fixture-only")
		r.Header.Set("Cookie", "session=fixture-only")
		r.Header.Set("X-Tenant", "other")
		if p != (identity.Principal{}) {
			r = r.WithContext(context.WithValue(r.Context(), principalKey{}, p))
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s HTTP status = %d, want %d: %s", method, w.Code, status, w.Body)
		}
		if status == http.StatusOK {
			var response struct {
				Error *struct{ Code int }
			}
			must(t, json.Unmarshal(w.Body.Bytes(), &response))
			if response.Error == nil && rpcCode != 0 || response.Error != nil && response.Error.Code != rpcCode {
				t.Fatalf("%s expected RPC code %d: %s", method, rpcCode, w.Body)
			}
		}
		return w
	}
	invoke(identity.Principal{}, "SendMessage", params, http.StatusUnauthorized, 0)
	invoke(otherTenant, "SendMessage", params, http.StatusNotFound, 0)
	invoke(bob, "SendMessage", params, http.StatusNotFound, 0)
	invoke(alice, "GetTask", `{"id":"task"}`, http.StatusOK, -32004)
	invoke(alice, "SendMessage", `{`+message+`,"tenant":"other"}`, http.StatusOK, -32602)
	invoke(alice, "SendMessage", `{"message":{"messageId":"caller-id","role":"ROLE_USER","parts":[{"text":"hello"}],"taskId":"task"}}`, http.StatusOK, -32602)
	if len(calls) != 0 {
		t.Fatal("rejected requests reached the upstream")
	}

	send := func(p identity.Principal) string {
		t.Helper()
		w := invoke(p, "SendMessage", params, http.StatusOK, 0)
		var response struct {
			Result struct {
				Message struct {
					ID    string `json:"messageId"`
					Parts []struct{ Data json.RawMessage }
				}
			}
		}
		must(t, json.Unmarshal(w.Body.Bytes(), &response))
		if response.Result.Message.ID != "reply" {
			t.Fatalf("missing upstream reply: %s", w.Body)
		}
		parts := response.Result.Message.Parts
		if len(parts) != 2 || string(parts[1].Data) != `{"id":9007199254740999,"magnitude":1e400}` {
			t.Fatalf("upstream reply data changed: %s", w.Body)
		}
		select {
		case call := <-calls:
			if call.Method != "SendMessage" || strings.Contains(string(call.Params), "ignored") || !strings.Contains(string(call.Params), `"text":"hello"`) {
				t.Fatalf("unexpected upstream request: %s %s", call.Method, call.Params)
			}
			var outbound struct {
				Message struct {
					ID    string `json:"messageId"`
					Parts []struct {
						Data struct{ IDs []int64 }
					}
				}
			}
			must(t, json.Unmarshal(call.Params, &outbound))
			if len(outbound.Message.Parts) != 2 {
				t.Fatalf("upstream message lost parts: %s", call.Params)
			}
			ids := outbound.Message.Parts[1].Data.IDs
			if len(ids) != 2 || ids[0] != 9007199254740993 || ids[1] != 9007199254740997 {
				t.Fatalf("upstream data integers lost precision: %v", ids)
			}
			return outbound.Message.ID
		default:
			t.Fatal("no upstream request")
			return ""
		}
	}
	aliceID := send(alice)
	if aliceID == "" || aliceID == "caller-id" || send(alice) != aliceID {
		t.Fatal("upstream message ID should be scoped and stable across retries")
	}
	must(t, svc.SetGrant(ctx, operator, gateway.Grant{Kind: bob.Kind, SubjectID: bob.SubjectID, Permission: grant.Permission}, true))
	if send(bob) == aliceID {
		t.Fatal("different callers share an upstream message ID")
	}
	must(t, svc.SetGrant(ctx, operator, grant, false))
	invoke(alice, "SendMessage", params, http.StatusNotFound, 0)
	if len(calls) != 0 {
		t.Fatal("revoked request reached the upstream")
	}

	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + "/task"}))
	taskReply := invoke(bob, "SendMessage", params, http.StatusOK, 0)
	type resultParts struct {
		Parts []struct{ Data json.RawMessage }
	}
	var result struct {
		Result struct {
			Task struct {
				Status    struct{ Message resultParts }
				History   []resultParts
				Artifacts []resultParts
			}
		}
	}
	must(t, json.Unmarshal(taskReply.Body.Bytes(), &result))
	task := result.Result.Task
	if len(task.History) != 1 || len(task.Artifacts) != 1 {
		t.Fatalf("upstream task reply lost history or artifacts: %s", taskReply.Body)
	}
	for _, check := range []struct {
		content resultParts
		want    string
	}{
		{task.Status.Message, `9007199254741001`},
		{task.History[0], `9007199254741003`},
		{task.Artifacts[0], `{"id":9007199254741005,"magnitude":1e400}`},
	} {
		if len(check.content.Parts) != 1 || string(check.content.Parts[0].Data) != check.want {
			t.Fatalf("upstream task reply lost number precision, want %s in %s", check.want, taskReply.Body)
		}
	}
	if len(calls) != 1 {
		t.Fatalf("task reply request count = %d, want 1", len(calls))
	}
	<-calls

	for path, code := range map[string]int{"/invalid": -32602, "/unsupported": -32004} {
		must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + path}))
		reply := invoke(bob, "SendMessage", params, http.StatusOK, code)
		if strings.Contains(reply.Body.String(), "private upstream detail") {
			t.Fatalf("upstream error details reached the caller: %s", reply.Body)
		}
	}

	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + "/redirect"}))
	w := invoke(bob, "SendMessage", params, http.StatusOK, -32603)
	if len(calls) != 0 || strings.Contains(w.Body.String(), provider.URL) {
		t.Fatal("redirect was followed or the upstream URL was exposed")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
