package grpctransport_test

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
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	runtimecatalog "github.com/miinhho/agent-board/internal/toolruntime/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGatewayRuntimeScopedService(t *testing.T) {
	const automation = "synthetic-catalog-automation-read-only-token"
	owner := identity.Actor{Namespace: "bookshop", Principal: identity.Principal{SubjectID: "reader", Kind: identity.User}}
	other := owner
	other.SubjectID = "other-reader"
	otherNamespace := owner
	otherNamespace.Namespace = "other-bookshop"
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
	var runtimes []config.RegisteredRuntimeSettings
	grants := make(map[string]runtimecatalog.Grant)
	for _, item := range []struct{ id, runtime, entry, file string }{{"catalog-function", runtimecatalog.HandlerRuntime, "fetch", "handler.wasm"}, {"catalog-cli", runtimecatalog.CLIRuntime, "_start", "cli.wasm"}} {
		path, err := filepath.Abs(filepath.Join("..", "..", "toolruntime", "testdata", item.file))
		mustWork(t, err)
		source, err := os.ReadFile(path)
		mustWork(t, err)
		a := runtimecatalog.Artifact{Path: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(source)), Runtime: item.runtime, Handler: item.entry, Credential: item.id + "-readonly"}
		policy := config.ApprovedCommandPolicy{ID: item.id, Revision: a.Revision(), Namespaces: []string{owner.Namespace}, InputSchema: json.RawMessage(`{"type":"object","required":["url"],"properties":{"url":{"type":"string"}},"additionalProperties":false}`), OutputSchema: json.RawMessage(`{"type":"object","required":["title"],"properties":{"title":{"type":"string"}}}`)}
		runtimes = append(runtimes, config.RegisteredRuntimeSettings{Namespace: owner.Namespace, Policy: policy, CapabilityID: item.id, CapabilityRevision: "v1", Artifact: a})
		grants[a.Credential] = runtimecatalog.Grant{Binding: runtimecatalog.Binding{Namespace: owner.Namespace, CapabilityID: item.id, CapabilityRevision: "v1", CommandID: policy.ID, CommandRevision: policy.Revision}, Subjects: []runtimecatalog.Subject{{User: owner.SubjectID}}, TokenFile: file, Destination: catalog.URL + "/inventory"}
	}
	client, store := approvedRuntimeGateway(t, activateApprovedRuntimeFixture(t, runtimes, grants, nil))
	ctx := approvedRuntimeActorContext(t.Context(), owner, true)
	otherCtx := approvedRuntimeActorContext(t.Context(), other, false)
	otherNamespaceCtx := approvedRuntimeActorContext(t.Context(), otherNamespace, true)
	const permission = "read.catalog"
	for _, item := range runtimes {
		_, err := client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: &gatewayv1.Capability{
			Id: item.CapabilityID, Revision: item.CapabilityRevision, Permission: permission,
			InputSchemaJson: item.Policy.InputSchema, OutputSchemaJson: item.Policy.OutputSchema,
			Command: &gatewayv1.CommandTarget{Id: item.Policy.ID, Revision: item.Policy.Revision},
		}})
		mustWork(t, err)
	}
	// Seed stale registry rows as they would appear after changing the manifest's
	// approved namespace, capability or public revision. Publication no longer
	// accepts these bindings; discovery and dispatch must still fence them.
	stale := func(namespace, id, revision string, item config.RegisteredRuntimeSettings) {
		t.Helper()
		mustWork(t, store.PutCapability(t.Context(), namespace, gateway.Capability{
			ID: id, Revision: revision, Permission: permission, InputSchema: string(item.Policy.InputSchema), OutputSchema: string(item.Policy.OutputSchema),
			Command: &gateway.CommandTarget{ID: item.Policy.ID, Revision: item.Policy.Revision},
		}))
	}
	for _, item := range runtimes {
		stale(otherNamespace.Namespace, item.CapabilityID, item.CapabilityRevision, item)
		stale(owner.Namespace, item.CapabilityID, "v2", item)
	}
	stale(owner.Namespace, "other-capability", "v1", runtimes[0])
	invoke := func(c context.Context, namespace, id, rev, input string) (*gatewayv1.InvokeCapabilityResponse, error) {
		return client.InvokeCapability(c, &gatewayv1.InvokeCapabilityRequest{Namespace: namespace, CapabilityId: id, Revision: rev, InputJson: []byte(input)})
	}
	data := fmt.Sprintf(`{"url":%q}`, catalog.URL+"/inventory")
	deny := func(t *testing.T, c context.Context, namespace, id, rev, input string, want codes.Code) {
		t.Helper()
		before, beforeElsewhere := requests.Load(), elsewhere.Load()
		res, err := invoke(c, namespace, id, rev, input)
		if status.Code(err) != want || res != nil || requests.Load() != before || elsewhere.Load() != beforeElsewhere {
			t.Fatalf("%s/%s@%s: got %v, %v; catalog requests +%d, alternate requests +%d", namespace, id, rev, res, err, requests.Load()-before, elsewhere.Load()-beforeElsewhere)
		}
	}
	deny(t, ctx, owner.Namespace, "catalog-cli", "v1", data, codes.NotFound)
	for _, id := range []string{owner.SubjectID, other.SubjectID} {
		_, err := client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Allowed: true, Grant: &gatewayv1.Grant{SubjectId: id, PrincipalKind: "user", Permission: permission}})
		mustWork(t, err)
	}
	_, err := client.SetGrant(otherNamespaceCtx, &gatewayv1.SetGrantRequest{Allowed: true, Grant: &gatewayv1.Grant{SubjectId: owner.SubjectID, PrincipalKind: "user", Permission: permission}})
	mustWork(t, err)
	_, err = client.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{VirtualServer: &gatewayv1.VirtualServer{
		Id: "catalog-function", Tools: []*gatewayv1.ToolBinding{{Alias: "read", CapabilityId: "catalog-function", Revision: "v1"}},
	}})
	mustWork(t, err)
	staleBinding := gateway.CommandBinding{CapabilityID: "other-capability", CapabilityRevision: "v1",
		Target: gateway.CommandTarget{ID: runtimes[0].Policy.ID, Revision: runtimes[0].Policy.Revision}}
	mustWork(t, store.WriteDirectPublication(t.Context(), owner.Namespace, gateway.VirtualServer{
		ID: "offline", Tools: []gateway.ToolBinding{{Alias: "read", CapabilityID: staleBinding.CapabilityID, Revision: staleBinding.CapabilityRevision}},
	}, nil, func(namespace string, binding gateway.CommandBinding) bool {
		return namespace == owner.Namespace && binding == staleBinding
	}))
	visible, err := client.ListVirtualServers(ctx, &gatewayv1.ListVirtualServersRequest{Namespace: owner.Namespace})
	mustWork(t, err)
	if len(visible.Ids) != 1 || visible.Ids[0] != "catalog-function" {
		t.Fatalf("misbound capability affected server discovery: %v", visible)
	}
	visible, err = client.ListVirtualServers(otherCtx, &gatewayv1.ListVirtualServersRequest{Namespace: owner.Namespace})
	mustWork(t, err)
	if len(visible.Ids) != 0 {
		t.Fatalf("credential-ineligible caller discovered servers: %v", visible)
	}
	listed, err := client.ListTools(ctx, &gatewayv1.ListToolsRequest{VirtualServerId: "catalog-function"})
	mustWork(t, err)
	if got := listed.GetTools(); len(got) != 1 || got[0].GetAlias() != "read" {
		t.Fatalf("approved command missing from published tools: %v", got)
	}
	unlisted, err := client.ListTools(ctx, &gatewayv1.ListToolsRequest{VirtualServerId: "offline"})
	mustWork(t, err)
	if got := unlisted.GetTools(); len(got) != 0 {
		t.Fatalf("unapproved command appeared in published tools: %v", got)
	}
	capabilities, err := client.ListCapabilities(ctx, &gatewayv1.ListCapabilitiesRequest{})
	mustWork(t, err)
	wantCapabilities := map[string]string{"catalog-function": "v1", "catalog-cli": "v1"}
	for _, capability := range capabilities.GetCapabilities() {
		if revision, ok := wantCapabilities[capability.GetId()]; !ok || capability.GetRevision() != revision {
			t.Fatalf("unexpected visible command revision: %v", capability)
		}
		delete(wantCapabilities, capability.GetId())
	}
	if len(wantCapabilities) != 0 {
		t.Fatalf("missing visible command revisions: %v", wantCapabilities)
	}
	before := requests.Load()
	invalid := `{"url":7}`
	_, absent := invoke(ctx, owner.Namespace, "absent", "v1", invalid)
	_, offline := invoke(ctx, owner.Namespace, "other-capability", "v1", invalid)
	if status.Code(absent) != codes.NotFound || status.Code(offline) != codes.NotFound || status.Convert(absent).Message() != status.Convert(offline).Message() {
		t.Fatalf("direct invocation revealed stale command eligibility: absent=%v, stale=%v", absent, offline)
	}
	_, absent = client.CallTool(ctx, &gatewayv1.CallToolRequest{VirtualServerId: "offline", Alias: "absent", ArgumentsJson: []byte(invalid)})
	_, offline = client.CallTool(ctx, &gatewayv1.CallToolRequest{VirtualServerId: "offline", Alias: "read", ArgumentsJson: []byte(invalid)})
	if status.Code(absent) != codes.NotFound || status.Code(offline) != codes.NotFound || status.Convert(absent).Message() != status.Convert(offline).Message() || requests.Load() != before {
		t.Fatalf("alias invocation revealed or dispatched stale command: absent=%v, stale=%v, requests=%d", absent, offline, requests.Load()-before)
	}
	for _, r := range runtimes {
		t.Run(r.CapabilityID, func(t *testing.T) {
			id := r.CapabilityID
			before := requests.Load()
			res, err := invoke(ctx, owner.Namespace, id, "v1", data)
			mustWork(t, err)
			if res.Failed || string(res.OutputJson) != `{"title":"A Field Guide"}` || requests.Load() != before+1 {
				t.Fatalf("wrong authenticated result: %s (catalog requests +%d)", res, requests.Load()-before)
			}
			deny(t, otherNamespaceCtx, otherNamespace.Namespace, id, "v1", data, codes.NotFound)
			deny(t, otherCtx, owner.Namespace, id, "v1", data, codes.NotFound)
			deny(t, ctx, owner.Namespace, id, "v2", data, codes.NotFound)
			deny(t, ctx, owner.Namespace, "other-capability", "v1", data, codes.NotFound)
			deny(t, ctx, owner.Namespace, id, "v1", strings.TrimSuffix(data, "}")+`,"handler":"echo"}`, codes.InvalidArgument)
			deny(t, ctx, owner.Namespace, id, "v1", fmt.Sprintf(`{"url":%q}`, forbidden.URL), codes.NotFound)
			redirect.Store(true)
			_, err = invoke(ctx, owner.Namespace, id, "v1", data)
			redirect.Store(false)
			if status.Code(err) != codes.NotFound || elsewhere.Load() != 0 {
				t.Fatalf("unauthorized destination received traffic or redirect was accepted: %v", err)
			}
			reflectCredential.Store(true)
			res, err = invoke(ctx, owner.Namespace, id, "v1", data)
			reflectCredential.Store(false)
			if status.Code(err) != codes.NotFound || res != nil || strings.Contains(err.Error(), automation) {
				t.Fatalf("credential-reflecting service exposed a result: %v", res)
			}
			wrongResult.Store(true)
			res, err = invoke(ctx, owner.Namespace, id, "v1", data)
			wrongResult.Store(false)
			mustWork(t, err)
			if !res.GetFailed() || !strings.Contains(string(res.OutputJson), "invalid output") {
				t.Fatalf("invalid downstream result accepted: %s", res)
			}
			mustWork(t, os.Remove(file))
			deny(t, ctx, owner.Namespace, id, "v1", data, codes.NotFound)
			mustWork(t, os.WriteFile(file, []byte(automation), 0600))
		})
	}
}
