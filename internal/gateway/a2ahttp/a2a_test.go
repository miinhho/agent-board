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
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.opentelemetry.io/otel/propagation"
)

type principalKey struct{}

const fixtureTraceParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSendMessageScopesForwardingAndRevocation(t *testing.T) {
	propagator := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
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
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("X-Tenant") != "" ||
			r.Header.Get("Baggage") != "" || r.Header.Get("Tracestate") != "" {
			t.Errorf("caller authority or trace metadata reached upstream: %s", r.URL)
		}
		if r.Header.Get("X-Transport-Fixture") != "a2a" || r.Header.Get("Traceparent") != fixtureTraceParent {
			t.Errorf("A2A upstream did not receive the transport marker and span identity: %v", r.Header)
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/provider", http.StatusTemporaryRedirect)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: "upstream", Value: "must-not-replay", Path: "/"})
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
		result := `{"message":{"contextId":"conversation","messageId":"reply","role":"ROLE_AGENT","parts":[{"text":"received"},{"data":{"id":9007199254740999,"magnitude":1e400}}]}}`
		if r.URL.Path == "/task" {
			result = `{"task":{"id":"task","contextId":"context","status":{"state":"TASK_STATE_COMPLETED","message":{"contextId":"context","messageId":"status","role":"ROLE_AGENT","parts":[{"data":9007199254741001}]}},"history":[{"messageId":"request","role":"ROLE_USER","parts":[{"data":9007199254741003}]}],"artifacts":[{"artifactId":"artifact","parts":[{"data":{"id":9007199254741005,"magnitude":1e400}}]}]}}`
		}
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":%s}`, call.ID, result)
	}))
	t.Cleanup(provider.Close)

	ctx := t.Context()
	operator := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "operator", Kind: identity.Workload}}
	alice := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "alice", Kind: identity.User}}
	bob := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "bob", Kind: identity.User}}
	otherNamespace := identity.Actor{Namespace: "other", Principal: identity.Principal{SubjectID: "alice", Kind: identity.User}}
	store, err := storage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	otherOperator := operator
	otherOperator.Namespace = otherNamespace.Namespace
	svc := gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == operator || p == otherOperator })
	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + "/provider"}))
	must(t, svc.PutCapability(ctx, operator, gateway.Capability{ID: "agent", UpstreamID: "provider", Protocol: gateway.A2A, Permission: "agent.send"}))
	grant := gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "agent.send"}
	must(t, svc.SetGrant(ctx, operator, grant, true))
	h, err := a2ahttp.NewHandlerWithTransport(svc, "agent", func(ctx context.Context) (identity.Actor, bool) {
		p, ok := ctx.Value(principalKey{}).(identity.Actor)
		return p, ok
	}, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		req = req.Clone(req.Context())
		req.Header.Set("X-Transport-Fixture", "a2a")
		propagator.Inject(req.Context(), propagation.HeaderCarrier(req.Header))
		return http.DefaultTransport.RoundTrip(req)
	}))
	must(t, err)

	const message = `"message":{"messageId":"caller-id","role":"ROLE_USER","parts":[{"text":"hello","metadata":{"ignored":true}},{"data":{"ids":[9007199254740993,9007199254740997],"magnitude":1.7976931348623157e308}}],"metadata":{"ignored":true},"extensions":["urn:ignored"]}`
	const params = `{` + message + `,"metadata":{"ignored":true}}`
	invoke := func(p identity.Actor, method, params string, status, rpcCode int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/a2a", strings.NewReader(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("A2A-Version", "1.0")
		if method == "SendStreamingMessage" {
			r.Header.Set("Accept", "text/event-stream")
		}
		r.Header.Set("Authorization", "Bearer fixture-only")
		r.Header.Set("Cookie", "session=fixture-only")
		r.Header.Set("X-Tenant", "other")
		r.Header.Set("Traceparent", fixtureTraceParent)
		r.Header.Set("Tracestate", "vendor=ingress-only")
		r.Header.Set("Baggage", "tenant=ingress-only")
		requestContext := propagator.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		if p != (identity.Actor{}) {
			requestContext = context.WithValue(requestContext, principalKey{}, p)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r.WithContext(requestContext))
		if w.Code != status {
			t.Fatalf("%s HTTP status = %d, want %d: %s", method, w.Code, status, w.Body)
		}
		if status == http.StatusOK {
			var response struct {
				Error  *struct{ Code int }
				Result json.RawMessage
			}
			body := w.Body.Bytes()
			if method == "SendStreamingMessage" {
				if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/event-stream") {
					t.Fatalf("expected SSE, got %s", body)
				}
				_, event, ok := strings.Cut(string(body), "\ndata: ")
				if !ok {
					t.Fatalf("expected an SSE error event, got %s", body)
				}
				body = []byte(strings.TrimSpace(event))
			}
			must(t, json.Unmarshal(body, &response))
			if response.Error == nil && rpcCode != 0 || response.Error != nil && (response.Error.Code != rpcCode || response.Result != nil) {
				t.Fatalf("%s expected RPC code %d: %s", method, rpcCode, w.Body)
			}
		}
		return w
	}
	invoke(identity.Actor{}, "SendMessage", params, http.StatusUnauthorized, 0)
	invoke(otherNamespace, "SendMessage", params, http.StatusNotFound, 0)
	invoke(bob, "SendMessage", params, http.StatusNotFound, 0)
	invoke(alice, "GetTask", `{"id":"task"}`, http.StatusOK, -32001)
	invoke(alice, "SendMessage", `{`+message+`,"tenant":"other"}`, http.StatusOK, -32602)
	invoke(alice, "SendMessage", `{"message":{"messageId":"caller-id","role":"ROLE_USER","parts":[{"text":"hello"}],"taskId":"task"}}`, http.StatusOK, -32001)
	overflow := strings.Replace(params, "1.7976931348623157e308", "1.7976931348623159e308", 1)
	invoke(alice, "SendMessage", overflow, http.StatusOK, -32602)
	invoke(alice, "SendStreamingMessage", overflow, http.StatusOK, -32602)
	if len(calls) != 0 {
		t.Fatal("rejected requests reached the upstream")
	}

	send := func(p identity.Actor) string {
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
						Data struct {
							IDs       []int64
							Magnitude json.RawMessage
						}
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
			if got := string(outbound.Message.Parts[1].Data.Magnitude); got != "1.7976931348623157e308" {
				t.Fatalf("upstream data changed at float64 range boundary: %s", got)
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
	must(t, svc.PutUpstream(ctx, otherOperator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + "/provider"}))
	must(t, svc.PutCapability(ctx, otherOperator, gateway.Capability{ID: "agent", UpstreamID: "provider", Protocol: gateway.A2A, Permission: "agent.send"}))
	must(t, svc.SetGrant(ctx, otherOperator, grant, true))
	otherID := send(otherNamespace)
	if otherID == aliceID || send(otherNamespace) != otherID {
		t.Fatal("same caller and message must have distinct, retry-stable upstream IDs in different namespaces")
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

func TestSendMessageBoundsUpstreamReply(t *testing.T) {
	const limit = 4 << 20
	const exact = `{"id":9007199254740993,"magnitude":1e400}`
	const message = `{"message":{"contextId":"conversation","messageId":"reply","role":"ROLE_AGENT","parts":[{"data":` + exact + `}]}}`
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ ID json.RawMessage }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode upstream call: %v", err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		prefix := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,`, req.ID)
		reply := prefix + `"result":` + message + `}`
		switch r.URL.Path {
		case "/limit", "/oversized-whitespace":
			suffix := limit - len(reply)
			if r.URL.Path == "/oversized-whitespace" {
				suffix++
			}
			_, _ = fmt.Fprint(w, reply)
			w.(http.Flusher).Flush() // Force a response without Content-Length.
			_, _ = fmt.Fprint(w, strings.Repeat(" ", suffix))
		case "/oversized-data":
			reply = prefix + `"result":` + strings.Replace(message, exact, `"`+strings.Repeat("x", limit)+`"`, 1) + `}`
			w.Header().Set("Content-Length", fmt.Sprint(len(reply)))
			_, _ = fmt.Fprint(w, reply)
		case "/trailing-data":
			_, _ = fmt.Fprint(w, reply+` {}`)
		case "/rpc-error", "/oversized-rpc-error":
			reply = prefix + `"error":{"code":-32602,"message":"private upstream detail"}}`
			if r.URL.Path == "/oversized-rpc-error" {
				reply += strings.Repeat(" ", limit)
			}
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, reply)
		case "/http-error":
			w.WriteHeader(http.StatusBadGateway)
			_, _ = fmt.Fprint(w, reply)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	t.Cleanup(provider.Close)

	ctx := t.Context()
	store, err := storage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	operator := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "operator"}}
	alice := identity.Actor{Namespace: "namespace", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	svc := gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == operator })
	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL}))
	must(t, svc.PutCapability(ctx, operator, gateway.Capability{ID: "agent", UpstreamID: "provider", Protocol: gateway.A2A, Permission: "agent.send"}))
	must(t, svc.SetGrant(ctx, operator, gateway.Grant{Kind: alice.Kind, SubjectID: alice.SubjectID, Permission: "agent.send"}, true))
	handler, err := a2ahttp.NewHandler(svc, "agent", func(context.Context) (identity.Actor, bool) { return alice, true })
	must(t, err)

	for _, tc := range []struct {
		path string
		code int
	}{
		{"/limit", 0},
		{"/oversized-whitespace", -32603},
		{"/oversized-data", -32603},
		{"/trailing-data", -32603},
		{"/rpc-error", -32602},
		{"/oversized-rpc-error", -32603},
		{"/http-error", -32603},
	} {
		t.Run(tc.path[1:], func(t *testing.T) {
			must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + tc.path}))
			const body = `{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":"caller","role":"ROLE_USER","parts":[{"text":"hello"}]}}}`
			r := httptest.NewRequest(http.MethodPost, "/a2a", strings.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("A2A-Version", "1.0")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			var response struct {
				Error  *struct{ Code int }
				Result json.RawMessage
			}
			must(t, json.Unmarshal(w.Body.Bytes(), &response))
			if w.Code != http.StatusOK {
				t.Fatalf("HTTP status = %d, want 200", w.Code)
			}
			var result struct {
				Message struct {
					Parts []struct{ Data json.RawMessage }
				}
			}
			if tc.code == 0 {
				must(t, json.Unmarshal(response.Result, &result))
				parts := result.Message.Parts
				if response.Error != nil || len(parts) != 1 || string(parts[0].Data) != exact {
					t.Fatalf("reply at byte limit lost exact data: %s", w.Body)
				}
			} else if response.Error == nil || response.Error.Code != tc.code || response.Result != nil || strings.Contains(w.Body.String(), "private upstream detail") {
				got := 0
				if response.Error != nil {
					got = response.Error.Code
				}
				t.Fatalf("expected sanitized RPC error %d without result, got code %d, result present: %t", tc.code, got, response.Result != nil)
			}
		})
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
