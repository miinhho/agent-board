package a2ahttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
)

func TestInstalledA2ADispatchAdmission(t *testing.T) {
	for _, tc := range []struct {
		name, method, change string
		framed, poll         bool
		wantCalls            []string
		wantCode             int
		wantDetail           string
	}{
		{name: "send", method: "SendMessage", wantCalls: []string{"SendMessage"}},
		{name: "send revoked", method: "SendMessage", change: "credential", wantCode: -32001},
		{name: "send repointed", method: "SendMessage", change: "selection", wantCode: -32001},
		{name: "read", method: "GetTask", wantCalls: []string{"GetTask"}},
		{name: "read outage", method: "GetTask", change: "outage", wantCode: -32603, wantDetail: "agentBoardAccess"},
		{name: "cancel", method: "CancelTask", wantCalls: []string{"CancelTask"}},
		{name: "cancel revoked", method: "CancelTask", change: "credential", wantCode: -32001},
		{name: "cancel grant revoked", method: "CancelTask", change: "grant", wantCode: -32001},
		{name: "poll", method: "SendMessage", poll: true, wantCalls: []string{"SendMessage", "GetTask"}},
		{name: "poll revoked", method: "SendMessage", poll: true, change: "credential", wantCalls: []string{"SendMessage"}, wantCode: -32001},
		{name: "poll task selection changed", method: "SendMessage", poll: true, change: "selection", wantCalls: []string{"SendMessage"}, wantCode: -32001},
		{name: "stream event admission revoked", method: "SendStreamingMessage", change: "event", wantCalls: []string{"SendStreamingMessage"}, wantCode: -32001},
		{name: "stream", method: "SendStreamingMessage", wantCalls: []string{"SendStreamingMessage"}},
		{name: "stream outage", method: "SendStreamingMessage", change: "outage", wantCode: -32603, wantDetail: "agentBoardAccess"},
		{name: "subscribe", method: "SubscribeToTask", wantCalls: []string{"SubscribeToTask"}},
		{name: "subscribe grant revoked", method: "SubscribeToTask", change: "grant", wantCode: -32001},
		{name: "framed send", method: "SendMessage", framed: true, wantCalls: []string{"SendMessage"}},
		{name: "framed operator revoked", method: "SendMessage", framed: true, change: "credential", wantCode: -32001},
		{name: "framed stale at send", method: "SendMessage", framed: true, change: "selection", wantCode: -32004, wantDetail: "agentBoardVerification"},
		{name: "framed read", method: "GetTask", framed: true, wantCalls: []string{"GetTask"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const remoteTask = "private-task"
			ctx := t.Context()
			calls := make(chan string, 8)
			provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct{ ID, Method string }
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.URL.Path != "/private-route" {
					t.Errorf("unexpected outbound routing/header: %s", r.URL.Path)
				}
				select {
				case calls <- req.Method:
				default:
					t.Error("unexpected extra requests")
				}
				state := "TASK_STATE_COMPLETED"
				if tc.poll && req.Method == "SendMessage" {
					state = "TASK_STATE_WORKING"
				}
				task := fmt.Sprintf(`{"id":%q,"contextId":"context","status":{"state":%q}}`, remoteTask, state)
				if req.Method == "SendMessage" || req.Method == "SendStreamingMessage" || req.Method == "SubscribeToTask" {
					task = `{"task":` + task + `}`
				}
				reply := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"result":%s}`, req.ID, task)
				if r.Header.Get("Accept") == "text/event-stream" {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprintf(w, "data: %s\n\n", reply)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, reply)
			}))
			defer provider.Close()
			svc := registry(t)
			op, actor := admin(alice.Namespace), alice
			if tc.framed {
				actor = op
			}
			upstream := gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: provider.URL + "/private-route"}
			must(t, svc.PutUpstream(ctx, op, upstream))
			allowAgent(t, svc, actor)
			grant := gateway.Grant{SubjectID: actor.SubjectID, Kind: actor.Kind, Permission: "send"}
			handle, err := svc.BindA2ATask(ctx, actor, "agent", gateway.A2ATaskRoute{Endpoint: upstream.Endpoint, RegistryUpstreamID: upstream.ID, UpstreamID: remoteTask, ContextID: "context"})
			must(t, err)
			path := "/agent"
			media := "application/json"
			var handler http.Handler
			params := fmt.Sprintf(`{"id":%q}`, handle)
			if tc.method == "SendMessage" || tc.method == "SendStreamingMessage" {
				params = proofSend
				if tc.poll {
					params = strings.Replace(params, `"returnImmediately":true`, `"returnImmediately":false`, 1)
				}
			}
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%q,"method":%q,"params":%s}`, proofID, tc.method, params)
			if tc.framed {
				mount := a2ahttp.OperatorMount{Namespace: actor.Namespace, CapabilityID: "agent", Fixture: gateway.A2ATarget{UpstreamID: upstream.ID, Endpoint: upstream.Endpoint}}
				verification := a2ahttp.NewVerification(map[string]a2ahttp.OperatorMount{path: mount})
				rows, err := verification.Index(ctx, svc, op)
				must(t, err)
				body = fmt.Sprintf(`{"verification":1,"tag":%q,"request":%s}`, rows[0].Tag, body)
				media = proofMedia
				handler, err = verification.RouteHandler(svc, path, mount.CapabilityID, principal(actor), provider.Client().Transport, nil)
				must(t, err)
			} else {
				handler, err = a2ahttp.NewHandlerWithTransport(svc, "agent", principal(actor), provider.Client().Transport)
				must(t, err)
			}
			checks := 0
			ctx = gateway.WithDispatchAdmission(ctx, func(ctx context.Context, requireOperator bool) error {
				checks++
				if requireOperator != tc.framed {
					t.Errorf("operator required: got %v want %v", requireOperator, tc.framed)
				}
				if tc.poll && checks == 1 {
					return nil
				}
				switch tc.change {
				case "credential":
					return fmt.Errorf("private credential: %w", gateway.ErrForbidden)
				case "event":
					if checks > 1 {
						return gateway.ErrForbidden
					}
					return nil
				case "outage":
					return fmt.Errorf("private authority: %w", gateway.ErrAuthorityUnavailable)
				case "grant":
					return svc.SetGrant(ctx, op, grant, false)
				case "selection":
					upstream.Endpoint = provider.URL + "/private-replacement"
					return svc.PutUpstream(ctx, op, upstream)
				default:
					return nil
				}
			})
			req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
			req.Header.Set("A2A-Version", "1.0")
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set("Content-Type", media)
			req.Header.Set("Authorization", "Bearer caller")
			req.Header.Set("Cookie", "local=only")
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			got := res.Body.String()
			wantChecks := 1
			if tc.poll || tc.change == "event" || tc.wantCode == 0 && (tc.method == "SendStreamingMessage" || tc.method == "SubscribeToTask") {
				wantChecks++
			}
			if checks != wantChecks || res.Code != http.StatusOK || strings.Contains(got, "private") {
				t.Fatalf("checks=%d want %d, status=%d, body=%s", checks, wantChecks, res.Code, got)
			}
			if tc.wantCode != 0 {
				if !strings.Contains(got, fmt.Sprintf(`"code":%d`, tc.wantCode)) || tc.wantDetail != "" && !strings.Contains(got, tc.wantDetail) {
					t.Fatalf("want code=%d detail=%q, got %s", tc.wantCode, tc.wantDetail, got)
				}
			} else if !strings.Contains(got, "TASK_STATE_COMPLETED") || strings.Contains(got, `"error"`) {
				t.Fatalf("expected completed task, got %s", got)
			}
			var gotCalls []string
			for len(calls) > 0 {
				gotCalls = append(gotCalls, <-calls)
			}
			if !reflect.DeepEqual(gotCalls, tc.wantCalls) {
				t.Fatalf("outbound requests = %v, want %v", gotCalls, tc.wantCalls)
			}
		})
	}
}
