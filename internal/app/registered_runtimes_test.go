package app

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGatewayRuntimeScopedService(t *testing.T) {
	const automation = "synthetic-catalog-automation-read-only-token"
	owner := identity.Actor{Namespace: "bookshop", Principal: identity.Principal{SubjectID: "reader", Kind: identity.User}}
	other := owner
	other.SubjectID = "other-reader"
	const userToken = "synthetic-bookshop-reader-session-token-1"
	const otherToken = "synthetic-bookshop-reader-session-token-2"
	t.Setenv("ACCESS_TOKEN", automation)
	var requests, elsewhere atomic.Int32
	var wrongResult, redirect, reflectCredential atomic.Bool
	forbidden := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	defer forbidden.Close()
	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/inventory" || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer "+automation {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		if redirect.Load() {
			http.Redirect(w, r, forbidden.URL, http.StatusTemporaryRedirect)
			return
		}
		if reflectCredential.Load() {
			_, _ = fmt.Fprintf(w, `{"title":"\u0073%s"}`, automation[1:])
			return
		}
		if wrongResult.Load() {
			_, _ = io.WriteString(w, `{"title":7}`)
			return
		}
		_, _ = io.WriteString(w, `{"title":"A Field Guide"}`)
	}))
	defer catalog.Close()
	file := filepath.Join(t.TempDir(), "catalog.token")
	mustWork(t, os.WriteFile(file, []byte(automation), 0600))
	cfg := &gatewaySettings{Operators: []identity.Actor{owner}, RuntimeCredentials: map[string]toolruntime.Grant{}}
	for _, item := range []struct{ id, runtime, entry, file string }{{"catalog-function", toolruntime.HandlerRuntime, "fetch", "handler.wasm"}, {"catalog-cli", toolruntime.CLIRuntime, "_start", "cli.wasm"}} {
		path := filepath.Join("..", "toolruntime", "testdata", item.file)
		source, err := os.ReadFile(path)
		mustWork(t, err)
		a := toolruntime.Artifact{Path: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(source)), Runtime: item.runtime, Handler: item.entry, Credential: item.id + "-readonly"}
		policy := approvedCommandPolicy{ID: item.id, Revision: a.Revision(), Tenants: []string{owner.Namespace}, InputSchema: json.RawMessage(`{"type":"object","required":["url"],"properties":{"url":{"type":"string"}},"additionalProperties":false}`), OutputSchema: json.RawMessage(`{"type":"object","required":["title"],"properties":{"title":{"type":"string"}}}`)}
		cfg.RegisteredRuntimes = append(cfg.RegisteredRuntimes, registeredRuntimeSettings{Policy: policy, CapabilityID: item.id, CapabilityRevision: "v1", Artifact: a})
		cfg.RuntimeCredentials[a.Credential] = toolruntime.Grant{Binding: toolruntime.Binding{CapabilityID: item.id, CapabilityRevision: "v1", CommandID: policy.ID, CommandRevision: policy.Revision}, Subjects: []toolruntime.Subject{{Tenant: owner.Namespace, User: owner.SubjectID}}, TokenFile: file, Destination: catalog.URL + "/inventory"}
	}
	settings := serviceSettings{DataDir: t.TempDir(), Gateway: cfg, Credentials: []auth.Credential{{Token: userToken, Principal: owner}, {Token: otherToken, Principal: other}}}
	client := gatewayv1.NewGatewayServiceClient(testConnection(t, startRole(t, Gateway, settings)))
	ctx := outgoingCredential(t.Context(), userToken)
	otherCtx := outgoingCredential(t.Context(), otherToken)
	register := func(name string, r registeredRuntimeSettings) {
		t.Helper()
		_, err := client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: &gatewayv1.Capability{Id: name, Revision: "v1", Permission: "read.catalog", InputSchemaJson: r.Policy.InputSchema, OutputSchemaJson: r.Policy.OutputSchema, Command: &gatewayv1.CommandTarget{Id: r.Policy.ID, Revision: r.Policy.Revision}}})
		mustWork(t, err)
	}
	for _, r := range cfg.RegisteredRuntimes {
		register(r.CapabilityID, r)
	}
	register("other-capability", cfg.RegisteredRuntimes[0])
	invoke := func(c context.Context, id, rev, input string) (*gatewayv1.InvokeCapabilityResponse, error) {
		return client.InvokeCapability(c, &gatewayv1.InvokeCapabilityRequest{CapabilityId: id, Revision: rev, InputJson: []byte(input)})
	}
	data := fmt.Sprintf(`{"url":%q}`, catalog.URL+"/inventory")
	deny := func(t *testing.T, c context.Context, id, rev, input string, want codes.Code) {
		t.Helper()
		before := requests.Load()
		res, err := invoke(c, id, rev, input)
		if status.Code(err) != want || res != nil || requests.Load() != before {
			t.Fatalf("%s@%s: got %v, %v; request delta %d", id, rev, res, err, requests.Load()-before)
		}
	}
	deny(t, ctx, "catalog-cli", "v1", data, codes.NotFound)
	for _, id := range []string{owner.SubjectID, other.SubjectID} {
		_, err := client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Allowed: true, Grant: &gatewayv1.Grant{SubjectId: id, PrincipalKind: "user", Permission: "read.catalog"}})
		mustWork(t, err)
	}
	for _, capID := range []string{"catalog-function", "other-capability"} {
		_, err := client.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{VirtualServer: &gatewayv1.VirtualServer{
			Id: capID, Tools: []*gatewayv1.ToolBinding{{Alias: "read", CapabilityId: capID, Revision: "v1"}},
		}})
		mustWork(t, err)
	}
	visible, err := client.ListVirtualServers(ctx, &gatewayv1.ListVirtualServersRequest{})
	mustWork(t, err)
	if len(visible.Ids) != 1 || visible.Ids[0] != "catalog-function" {
		t.Fatalf("misbound capability affected server discovery: %v", visible)
	}
	visible, err = client.ListVirtualServers(otherCtx, &gatewayv1.ListVirtualServersRequest{})
	mustWork(t, err)
	if len(visible.Ids) != 0 {
		t.Fatalf("credential-ineligible caller discovered servers: %v", visible)
	}
	for _, r := range cfg.RegisteredRuntimes {
		t.Run(r.CapabilityID, func(t *testing.T) {
			id := r.CapabilityID
			res, err := invoke(ctx, id, "v1", data)
			mustWork(t, err)
			if res.Failed || string(res.OutputJson) != `{"title":"A Field Guide"}` {
				t.Fatalf("wrong authenticated result: %s", res)
			}
			deny(t, otherCtx, id, "v1", data, codes.NotFound)
			deny(t, ctx, id, "v2", data, codes.NotFound)
			deny(t, ctx, "other-capability", "v1", data, codes.NotFound)
			deny(t, ctx, id, "v1", strings.TrimSuffix(data, "}")+`,"handler":"echo"}`, codes.InvalidArgument)
			deny(t, ctx, id, "v1", fmt.Sprintf(`{"url":%q}`, forbidden.URL), codes.NotFound)
			redirect.Store(true)
			_, err = invoke(ctx, id, "v1", data)
			redirect.Store(false)
			if status.Code(err) != codes.NotFound || elsewhere.Load() != 0 {
				t.Fatalf("unauthorized destination received traffic or redirect was accepted: %v", err)
			}
			reflectCredential.Store(true)
			res, err = invoke(ctx, id, "v1", data)
			reflectCredential.Store(false)
			if status.Code(err) != codes.NotFound || res != nil || strings.Contains(err.Error(), automation) {
				t.Fatalf("credential-reflecting service exposed a result: %v", res)
			}
			wrongResult.Store(true)
			res, err = invoke(ctx, id, "v1", data)
			wrongResult.Store(false)
			mustWork(t, err)
			if !res.GetFailed() || !strings.Contains(string(res.OutputJson), "invalid output") {
				t.Fatalf("invalid downstream result accepted: %s", res)
			}
			mustWork(t, os.Remove(file))
			deny(t, ctx, id, "v1", data, codes.NotFound)
			mustWork(t, os.WriteFile(file, []byte(automation), 0600))
		})
	}
}
