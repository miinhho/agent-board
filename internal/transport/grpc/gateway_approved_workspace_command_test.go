package grpctransport_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	workspacestore "github.com/miinhho/agent-board/internal/workspace/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestWorkspaceApprovedCommandLocal(t *testing.T) {
	t.Setenv("OPEN_SANDBOX_API_KEY", "ambient-provider-key-must-not-be-used")
	owner := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	target := gateway.CommandTarget{ID: "increment", Revision: "v1"}
	binding := gateway.CommandBinding{CapabilityID: "cap", CapabilityRevision: "r1", Target: target}
	const inputSchema = `{"type":"object","properties":{"n":{"type":"integer","maximum":9007199254740993}},"required":["n"]}`
	const outputSchema = `{"type":"object","properties":{"result":{"type":"integer","maximum":9007199254740995}},"required":["result"]}`
	policy, err := gateway.NewCommandPolicy(target, map[string]struct{}{owner.Namespace: {}},
		gateway.Definition{InputSchema: []byte(inputSchema), OutputSchema: []byte(outputSchema)})
	mustWork(t, err)
	var creates, deletes atomic.Int32
	var outsideOutputSchema atomic.Bool
	const argv = "/usr/bin/approved"
	const input = `{"n":9007199254740993}`
	const output = `{"result":9007199254740995}`
	const image = "registry.test/command@sha256:0000000000000000000000000000000000000000000000000000000000000000"
	const execdToken = "fixture-private-execd-token"
	checkControl := func(r *http.Request) {
		if len(r.Header.Values("OPEN-SANDBOX-API-KEY")) != 0 {
			t.Errorf("%s %s: empty Workspace API key acquired an ambient credential", r.Method, r.URL.Path)
		}
	}
	checkExecd := func(r *http.Request) {
		checkControl(r)
		if r.Header.Get("X-Execd-Access-Token") != execdToken {
			t.Errorf("%s %s: missing endpoint credential", r.Method, r.URL.Path)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		checkControl(r)
		creates.Add(1)
		var create struct{ Image struct{ URI string } }
		if err := json.NewDecoder(r.Body).Decode(&create); err != nil || create.Image.URI != image {
			t.Errorf("create did not use pinned image: %+v, %v", create, err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(map[string]any{"id": "private", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Minute)}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /v1/sandboxes/private/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		checkControl(r)
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{
			"endpoint": "http://" + r.Host + "/execd",
			"headers":  map[string]string{"X-Execd-Access-Token": execdToken},
		}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /execd/ping", func(w http.ResponseWriter, r *http.Request) {
		checkExecd(r)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		checkExecd(r)
		var command struct{ Argv []string }
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil || !slices.Equal(command.Argv, []string{argv, input}) {
			t.Errorf("provider lost literal args: %+v, %v", command, err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		value := output
		if outsideOutputSchema.Load() {
			value = `{"result":9007199254740996}`
		}
		if _, err := fmt.Fprintf(w, "data: {\"type\":\"stdout\",\"text\":%q}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n", value); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("DELETE /v1/sandboxes/private", func(w http.ResponseWriter, r *http.Request) {
		checkControl(r)
		deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	provider := httptest.NewServer(mux)
	t.Cleanup(provider.Close)
	adapter, err := opensandbox.New(opensandbox.Config{URL: provider.URL, AllowLoopbackHTTP: true})
	mustWork(t, err)
	store, err := workspacestore.OpenSQLiteWithCreatePolicy(t.Context(), filepath.Join(t.TempDir(), "workspace.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	managed, err := workspace.NewPolicyService(store, adapter, workspace.CreatePolicyLimits{
		ApprovedImages: []string{image}, MaxTTL: 5 * time.Minute, ApprovedCommandMaxTTL: 5 * time.Minute,
	}, func(ctx context.Context, actor identity.Actor) (bool, error) {
		return rpcauth.IsOperator(ctx, actor), nil
	})
	mustWork(t, err)
	t.Cleanup(managed.StopObservers)
	commands := workspace.NewApprovedCommands(managed.Service, map[workspace.ApprovedCommandTarget]workspace.ApprovedCommand{
		workspace.ApprovedCommandTarget(target): {
			Policy: policy,
			Definition: workspace.ApprovedCommandDefinition{
				Image: image, Argv: []string{argv}, MaxInputBytes: gateway.MaxCommandInput,
				MaxOutputBytes: gateway.MaxCommandOutput, Timeout: 5 * time.Second,
			},
		},
	})
	router := gateway.NewCommandRouter(1, true)
	router.BindApprovedWorkspace(app.LocalWorkspaceCommands{ApprovedCommands: commands}, map[gateway.CommandApprovalKey]struct{}{{Namespace: owner.Namespace, Binding: binding}: {}},
		func(target gateway.CommandTarget) *gateway.CommandPolicy { return policy })
	client, _ := approvedRuntimeGateway(t, router)
	ctx := approvedRuntimeActorContext(t.Context(), owner, true)
	wireTarget := &gatewayv1.CommandTarget{Id: target.ID, Revision: target.Revision}
	capability := &gatewayv1.Capability{
		Id: binding.CapabilityID, Revision: binding.CapabilityRevision, Permission: "use.command", Command: wireTarget,
		InputSchemaJson: []byte(inputSchema), OutputSchemaJson: []byte(outputSchema),
	}
	badProtocol := proto.CloneOf(capability)
	badProtocol.Protocol = gatewayv1.Protocol(99)
	if _, err := client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: badProtocol}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown command protocol accepted: %v", err)
	}
	_, err = client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: capability})
	mustWork(t, err)
	_, err = client.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{VirtualServer: &gatewayv1.VirtualServer{Id: "tools", Tools: []*gatewayv1.ToolBinding{{
		Alias: "increment", CapabilityId: binding.CapabilityID, Revision: binding.CapabilityRevision,
	}}}})
	mustWork(t, err)
	grant := &gatewayv1.Grant{PrincipalKind: "user", SubjectId: owner.SubjectID, Permission: capability.Permission}
	_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Grant: grant, Allowed: true})
	mustWork(t, err)
	detail, err := client.InspectCommandRevision(ctx, &gatewayv1.InspectCommandRevisionRequest{
		CapabilityId: binding.CapabilityID, Revision: binding.CapabilityRevision,
	})
	mustWork(t, err)
	imageLocator, digest, _ := strings.Cut(image, "@")
	assertInspectionWire(t, detail, &gatewayv1.InspectCommandRevisionResponse{
		Command: wireTarget, DeploymentMatch: gatewayv1.CommandDeploymentMatch_COMMAND_DEPLOYMENT_MATCH_LOCAL_WORKSPACE,
		WorkspaceImageDigest: digest, InvocationAllowed: true,
	}, imageLocator, argv, provider.URL, execdToken)
	if creates.Load() != 0 {
		t.Fatal("inspection allocated a sandbox")
	}
	req := &gatewayv1.CallToolRequest{VirtualServerId: "tools", Alias: "increment"}
	for _, invalid := range []string{`{"n":"not a number"}`, `{"n":40,"n":0}`, `{"n":9007199254740993.1}`, `{"n":9007199254740994}`} {
		req.ArgumentsJson = []byte(invalid)
		if _, err := client.CallTool(ctx, req); status.Code(err) != codes.InvalidArgument || creates.Load() != 0 {
			t.Fatalf("invalid input %s dispatched: %v, created = %d", invalid, err, creates.Load())
		}
	}
	req.ArgumentsJson = []byte(input)
	response, err := client.CallTool(ctx, req)
	mustWork(t, err)
	var result struct {
		IsError           bool
		StructuredContent json.RawMessage
		Content           []struct{ Text string }
	}
	mustWork(t, json.Unmarshal(response.GetResultJson(), &result))
	if result.IsError || string(result.StructuredContent) != output || creates.Load() != 1 || deletes.Load() != 1 {
		t.Fatalf("isolated tool result = %s, create requests = %d, deletion requests = %d", response.GetResultJson(), creates.Load(), deletes.Load())
	}
	outsideOutputSchema.Store(true)
	response, err = client.CallTool(ctx, req)
	mustWork(t, err)
	result.StructuredContent = nil
	mustWork(t, json.Unmarshal(response.GetResultJson(), &result))
	if !result.IsError || result.StructuredContent != nil ||
		len(result.Content) != 1 || result.Content[0].Text != "approved command returned invalid output" ||
		creates.Load() != 2 || deletes.Load() != 2 {
		t.Fatalf("out-of-schema result was exposed or deletion was not requested: %s", response.GetResultJson())
	}
	_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Namespace: owner.Namespace, Grant: grant})
	mustWork(t, err)
	if _, err := client.CallTool(ctx, req); status.Code(err) != codes.NotFound || creates.Load() != 2 {
		t.Fatalf("revoked tool allocated sandbox: %v, created = %d", err, creates.Load())
	}
	if _, err := client.InvokeCapability(ctx, &gatewayv1.InvokeCapabilityRequest{
		CapabilityId: binding.CapabilityID, Revision: binding.CapabilityRevision, InputJson: []byte(input),
	}); status.Code(err) != codes.NotFound || creates.Load() != 2 {
		t.Fatalf("direct invocation bypassed revoked grant: %v, created = %d", err, creates.Load())
	}
}
