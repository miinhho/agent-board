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
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/provider", http.StatusTemporaryRedirect)
			return
		}
		if r.URL.RequestURI() != "/provider" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("X-Tenant") != "" {
			t.Errorf("unexpected upstream URL or caller authority: %s", r.URL)
		}
		var call upstreamCall
		if err := json.NewDecoder(r.Body).Decode(&call); err != nil {
			t.Errorf("decode upstream call: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case calls <- call:
		default:
			t.Error("too many upstream calls")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"message":{"messageId":"reply","role":"ROLE_AGENT","parts":[{"text":"received"}]}}}`, call.ID)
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
					ID string `json:"messageId"`
				}
			}
		}
		must(t, json.Unmarshal(w.Body.Bytes(), &response))
		if response.Result.Message.ID != "reply" {
			t.Fatalf("missing upstream reply: %s", w.Body)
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
