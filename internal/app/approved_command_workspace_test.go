package app

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/rpcauth"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestWorkspaceApprovedCommandLocal(t *testing.T) {
	t.Setenv("OPEN_SANDBOX_API_KEY", "ambient-provider-key-must-not-be-used")
	checkWorkspaceApprovedCommand(t, "")
}

func checkWorkspaceApprovedCommand(t *testing.T, tlsDir string) {
	t.Helper()
	owner := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "gateway", Kind: identity.Workload}}
	userToken, workerToken := strings.Repeat("u", 32), strings.Repeat("w", 32)
	secret, rawSecret := strings.Repeat("s", 32), strings.Repeat("d", 32)
	policy := exampleCommandPolicy(owner.Namespace)
	var creates, deletes atomic.Int32
	var outsideOutputSchema atomic.Bool
	policy.InputSchema = json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer","maximum":9007199254740993}},"required":["n"]}`)
	policy.OutputSchema = json.RawMessage(`{"type":"object","properties":{"result":{"type":"integer","maximum":9007199254740995}},"required":["result"]}`)
	otherOwner, otherWorker := owner, worker
	if tlsDir != "" {
		otherOwner.Namespace, otherWorker.Namespace = "other", "other"
		policy.Namespaces = append(policy.Namespaces, otherOwner.Namespace)
	}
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
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil || len(command.Argv) != 2 || command.Argv[0] != "/usr/bin/approved" || command.Argv[1] != input {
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
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), CommandDelegation: secret, WorkspaceDelegation: rawSecret,
		Gateway: &gatewaySettings{CommandWorkloads: map[string]workload{owner.Namespace: {SubjectID: worker.SubjectID, Token: workerToken}}},
		Workspace: &workspaceSettings{URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "unused", Commands: []workspaceCommandSettings{{
			Policy: policy, Image: image, Argv: []string{"/usr/bin/approved"},
		}}},
	}, []fixtureCredential{{Token: userToken, Principal: owner}, {Token: workerToken, Principal: worker}}, owner)
	role := Role("gateway,workspace")
	addr := ""
	if tlsDir != "" {
		fixtureMember(&cfg, otherOwner)
		fixtureMember(&cfg, otherWorker)
		cfg.Gateway.CommandWorkloads[otherOwner.Namespace] = workload{SubjectID: worker.SubjectID, Token: workerToken}
		peer := cfg
		peer.TLS = tlsFiles{Cert: filepath.Join(tlsDir, "trusted-leaf.pem"), Key: filepath.Join(tlsDir, "trusted-key.pem")}
		addr = "tls://" + startRole(t, Workspace, peer).listener.Addr().String()
		cfg.Gateway.Commands = []remoteCommandSettings{{Address: addr, Policy: policy}}
		role = Gateway
	}
	conn := testConnection(t, startRole(t, role, cfg))
	wsConn := conn
	if addr != "" {
		var err error
		wsConn, err = dialService(addr)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, wsConn.Close()) })
	}
	command := workspacev1.NewApprovedCommandServiceClient(wsConn)
	workerCtx := rpcauth.Outgoing(t.Context(), workerToken)
	cmdReq := &workspacev1.InvokeApprovedCommandRequest{Namespace: owner.Namespace, CommandId: policy.ID, Revision: policy.Revision, ArgumentsJson: []byte(input)}
	if _, err := command.InvokeApprovedCommand(workerCtx, cmdReq); status.Code(err) != codes.PermissionDenied || creates.Load() != 0 {
		t.Fatalf("workload bypassed delegation: %v, created = %d", err, creates.Load())
	}
	delegation, err := auth.NewDelegation(secret)
	mustWork(t, err)
	badToken, err := delegation.IssueCommand(owner, worker.SubjectID, policy.ID, "wrong-revision", time.Now())
	mustWork(t, err)
	unscoped := metadata.AppendToOutgoingContext(workerCtx, grpctransport.WorkspaceCommandDelegationHeader, badToken)
	if _, err := command.InvokeApprovedCommand(unscoped, cmdReq); status.Code(err) != codes.PermissionDenied || creates.Load() != 0 {
		t.Fatalf("mismatched revision allocated sandbox: %v, created = %d", err, creates.Load())
	}
	if addr != "" {
		// The signed owner and the authenticated workload are members of both
		// namespaces, and this exact target is approved in both.
		wrongNamespace, err := delegation.IssueCommand(otherOwner, otherWorker.SubjectID, policy.ID, policy.Revision, time.Now())
		mustWork(t, err)
		signed := metadata.AppendToOutgoingContext(workerCtx, grpctransport.WorkspaceCommandDelegationHeader, wrongNamespace)
		if _, err := command.InvokeApprovedCommand(signed, cmdReq); status.Code(err) != codes.PermissionDenied || creates.Load() != 0 {
			t.Fatalf("mismatched signed namespace allocated sandbox: %v, created = %d", err, creates.Load())
		}
	}
	client := gatewayv1.NewGatewayServiceClient(conn)
	ctx := rpcauth.Outgoing(t.Context(), userToken)
	grant := registerApprovedCommandFixture(t, ctx, client, owner.Namespace, policy)
	req := &gatewayv1.CallToolRequest{Namespace: owner.Namespace, VirtualServerId: "tools", Alias: "increment", ArgumentsJson: []byte(`{"n":9007199254740993.1}`)}
	if _, err := client.CallTool(ctx, req); status.Code(err) != codes.InvalidArgument || creates.Load() != 0 {
		t.Fatalf("rounded fractional value bypassed typed input: %v, created = %d", err, creates.Load())
	}
	req.ArgumentsJson = []byte(`{"n":9007199254740994}`)
	if _, err := client.CallTool(ctx, req); status.Code(err) != codes.InvalidArgument || creates.Load() != 0 {
		t.Fatalf("value above exact integer maximum reached sandbox: %v, created = %d", err, creates.Load())
	}
	req.ArgumentsJson = []byte(input)
	response, err := client.CallTool(ctx, req)
	mustWork(t, err)
	var result struct {
		IsError           bool
		StructuredContent json.RawMessage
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
	if !result.IsError || result.StructuredContent != nil || creates.Load() != 2 || deletes.Load() != 2 {
		t.Fatalf("out-of-schema result was exposed or deletion was not requested: %s", response.GetResultJson())
	}
	_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Namespace: owner.Namespace, Grant: grant})
	mustWork(t, err)
	if _, err := client.CallTool(ctx, req); status.Code(err) != codes.NotFound || creates.Load() != 2 {
		t.Fatalf("revoked tool allocated sandbox: %v, created = %d", err, creates.Load())
	}
}
