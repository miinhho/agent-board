package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const externalCommandID, externalCommandRevision = "increment", "v1"

func TestApprovedCommandSchemaReferencesAtStartup(t *testing.T) {
	file := filepath.Join(t.TempDir(), "value.json")
	mustWork(t, os.WriteFile(file, []byte(`{"type":"integer"}`), 0600))
	fileURL := (&url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(file), "/")}).String()
	schema := func(ref string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"type":"object","$defs":{"value":{"type":"integer"}},"properties":{"n":{"$ref":%q}}}`, ref))
	}
	for _, external := range []string{"none", "input", "output"} {
		t.Run(external, func(t *testing.T) {
			policy := exampleCommandPolicy("tenant")
			policy.InputSchema, policy.OutputSchema = schema("#/$defs/value"), schema("#/$defs/value")
			switch external {
			case "input":
				policy.InputSchema = schema(fileURL)
			case "output":
				policy.OutputSchema = schema(fileURL)
			}
			cfg := serviceSettings{
				DataDir: t.TempDir(), Credentials: []auth.Credential{{Token: strings.Repeat("u", 32),
					Principal: identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}}},
				Workspace: &workspaceSettings{URL: "http://127.0.0.1:1", AllowLoopbackHTTP: true, DefaultImage: "unused", Commands: []workspaceCommandSettings{{
					Policy: policy, Image: "image@sha256:" + strings.Repeat("a", 64), Argv: []string{"program"},
				}}},
			}
			options, err := configuredOptions(Config{Role: Workspace, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, cfg)})
			mustWork(t, err)
			app := fx.New(options, fx.NopLogger)
			err = app.Start(t.Context())
			if err == nil {
				t.Cleanup(func() { mustWork(t, app.Stop(context.Background())) })
			}
			if external == "none" {
				mustWork(t, err)
			} else if err == nil || !strings.Contains(err.Error(), external+" schema") {
				t.Fatalf("startup with external %s reference: %v", external, err)
			}
		})
	}
}

func TestRegisteredExternalCommandWithoutWorkspace(t *testing.T) {
	owner := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "gateway", Kind: identity.Workload}}
	userToken, workerToken, secret := strings.Repeat("u", 32), strings.Repeat("w", 32), strings.Repeat("s", 32)
	peer := startApprovedCommandFixture(t, worker, workerToken, secret)
	policy := exampleCommandPolicy(owner.Namespace)
	settings := serviceSettings{
		DataDir: t.TempDir(), CommandDelegation: secret, Credentials: []auth.Credential{{Token: userToken, Principal: owner}},
		Gateway: &gatewaySettings{Operators: []identity.Actor{owner}, Commands: []remoteCommandSettings{{Policy: policy, Address: peer.address}},
			CommandWorkloads: map[string]workload{owner.Namespace: {SubjectID: worker.SubjectID, Token: workerToken}}},
		Workspace: &workspaceSettings{URL: "disabled provider must not be initialized"},
	}
	conn := testConnection(t, startRole(t, Gateway, settings))
	client := gatewayv1.NewGatewayServiceClient(conn)
	ctx := outgoingCredential(t.Context(), userToken)
	grant := registerApprovedCommandFixture(t, ctx, client, policy)
	routes, err := client.ListTools(ctx, &gatewayv1.ListToolsRequest{VirtualServerId: "tools"})
	mustWork(t, err)
	if len(routes.GetTools()) != 1 || routes.GetTools()[0].GetAlias() != "increment" {
		t.Fatalf("registered command absent from tool listing: %v", routes)
	}
	unknown := &gatewayv1.Capability{Id: "bad-protocol", Permission: "use.command", Protocol: gatewayv1.Protocol(99),
		Command: &gatewayv1.CommandTarget{Id: policy.ID, Revision: policy.Revision}}
	if _, err := client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: unknown}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown command protocol accepted: %v", err)
	}
	offline := &gatewayv1.Capability{Id: "offline-cap", Permission: "use.command",
		Command: &gatewayv1.CommandTarget{Id: policy.ID, Revision: "absent"}}
	_, err = client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: offline})
	mustWork(t, err)
	_, err = client.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{VirtualServer: &gatewayv1.VirtualServer{
		Id: "offline", Tools: []*gatewayv1.ToolBinding{{Alias: "increment", CapabilityId: offline.GetId()}},
	}})
	mustWork(t, err)
	servers, err := client.ListVirtualServers(ctx, &gatewayv1.ListVirtualServersRequest{})
	mustWork(t, err)
	if got := servers.GetIds(); len(got) != 1 || got[0] != "tools" {
		t.Fatalf("discovered unavailable server: %v", got)
	}
	unavailable, err := client.ListTools(ctx, &gatewayv1.ListToolsRequest{VirtualServerId: "offline"})
	mustWork(t, err)
	if got := unavailable.GetTools(); len(got) != 0 {
		t.Fatalf("discovered unavailable tools: %v", got)
	}
	listed, err := client.ListCapabilities(ctx, &gatewayv1.ListCapabilitiesRequest{})
	mustWork(t, err)
	if got := listed.GetCapabilities(); len(got) != 1 || got[0].GetCommand().GetRevision() != policy.Revision {
		t.Fatalf("listed capabilities = %v", got)
	}
	req := &gatewayv1.CallToolRequest{VirtualServerId: "tools", Alias: "increment", ArgumentsJson: []byte(`{"n":40}`)}
	res, err := client.CallTool(ctx, req)
	mustWork(t, err)
	var got struct {
		StructuredContent struct{ Result int }
		IsError           bool
	}
	mustWork(t, json.Unmarshal(res.GetResultJson(), &got))
	if got.IsError || got.StructuredContent.Result != 42 || peer.invocations.Load() != 1 {
		t.Fatalf("call did not return the invoked process's result: %s (%d processes)", res.GetResultJson(), peer.invocations.Load())
	}
	for _, input := range []string{`{"n":"not a number"}`, `{"n":40,"n":0}`} {
		req.ArgumentsJson = []byte(input)
		if _, err := client.CallTool(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid %s: %v", input, err)
		}
	}
	_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Grant: grant})
	mustWork(t, err)
	req.ArgumentsJson = []byte(`{"n":40}`)
	if _, err := client.CallTool(ctx, req); status.Code(err) != codes.NotFound || peer.invocations.Load() != 1 {
		t.Fatalf("revoked command reached the executor: %v (%d processes)", err, peer.invocations.Load())
	}
	// The same executable may back a separately versioned, unpublished
	// public contract; neither describing nor running it bypasses the grant.
	_, err = client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: &gatewayv1.Capability{
		Id: "cap", Revision: "public-3", InputSchemaJson: policy.InputSchema, OutputSchemaJson: policy.OutputSchema,
		Permission: grant.Permission, Command: &gatewayv1.CommandTarget{Id: policy.ID, Revision: policy.Revision},
	}})
	mustWork(t, err)
	request := &gatewayv1.InvokeCapabilityRequest{CapabilityId: "cap", Revision: "public-3", InputJson: req.ArgumentsJson}
	if _, err := client.InvokeCapability(ctx, request); status.Code(err) != codes.NotFound || peer.invocations.Load() != 1 {
		t.Fatalf("direct invocation bypassed revoked grant: %v", err)
	}
	_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Grant: grant, Allowed: true})
	mustWork(t, err)
	if _, err := client.InvokeCapability(ctx, &gatewayv1.InvokeCapabilityRequest{CapabilityId: offline.Id, InputJson: req.ArgumentsJson}); status.Code(err) != codes.NotFound {
		t.Fatalf("direct invocation bypassed executable eligibility: %v", err)
	}
	direct, err := client.InvokeCapability(ctx, request)
	mustWork(t, err)
	if direct.Failed || string(direct.OutputJson) != `{"result":42}` || peer.invocations.Load() != 2 {
		t.Fatalf("unexpected neutral executable result: %v (%d processes)", direct, peer.invocations.Load())
	}
	if _, err := workspacev1.NewWorkspaceServiceClient(conn).GetWorkspace(ctx, &workspacev1.GetWorkspaceRequest{WorkspaceId: "missing"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("Gateway-only process exposed Workspace: %v", err)
	}
}

func TestRegisteredCommandPeerTimeout(t *testing.T) {
	owner := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "gateway", Kind: identity.Workload}}
	userToken, workerToken, secret := strings.Repeat("u", 32), strings.Repeat("w", 32), strings.Repeat("s", 32)
	peer := startApprovedCommandFixture(t, worker, workerToken, secret)
	policy := exampleCommandPolicy(owner.Namespace)
	cfg := serviceSettings{
		DataDir: t.TempDir(), CommandDelegation: secret, Credentials: []auth.Credential{{Token: userToken, Principal: owner}},
		Gateway: &gatewaySettings{Operators: []identity.Actor{owner},
			Commands:         []remoteCommandSettings{{Policy: policy, Address: peer.address, Timeout: "250ms"}},
			CommandWorkloads: map[string]workload{owner.Namespace: {SubjectID: worker.SubjectID, Token: workerToken}}},
	}
	client := gatewayv1.NewGatewayServiceClient(testConnection(t, startRole(t, Gateway, cfg)))
	ctx, cancel := context.WithTimeout(outgoingCredential(t.Context(), userToken), 3*time.Second)
	defer cancel()
	registerApprovedCommandFixture(t, ctx, client, policy)
	result, err := client.CallTool(ctx, &gatewayv1.CallToolRequest{VirtualServerId: "tools", Alias: "increment", ArgumentsJson: []byte(`{"n":-1}`)})
	mustWork(t, err)
	if !strings.Contains(string(result.GetResultJson()), "exceeded its deadline") {
		t.Fatalf("peer timeout did not become a bounded tool failure: %s", result.GetResultJson())
	}
	select {
	case <-peer.canceled:
	case <-ctx.Done():
		t.Fatal("timed-out peer did not observe cancellation")
	}
}

func exampleCommandPolicy(tenant string) approvedCommandPolicy {
	return approvedCommandPolicy{ID: externalCommandID, Revision: externalCommandRevision, Tenants: []string{tenant},
		InputSchema:  json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"],"additionalProperties":false}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"result":{"type":"integer"}},"required":["result"],"additionalProperties":false}`)}
}

func registerApprovedCommandFixture(t *testing.T, ctx context.Context, c gatewayv1.GatewayServiceClient, policy approvedCommandPolicy) *gatewayv1.Grant {
	t.Helper()
	_, err := c.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Capability: &gatewayv1.Capability{
		Id: "cap", Permission: "use.command", Command: &gatewayv1.CommandTarget{Id: policy.ID, Revision: policy.Revision},
	}})
	mustWork(t, err)
	_, err = c.PutVirtualServer(ctx, &gatewayv1.PutVirtualServerRequest{VirtualServer: &gatewayv1.VirtualServer{Id: "tools", Tools: []*gatewayv1.ToolBinding{{Alias: "increment", CapabilityId: "cap"}}}})
	mustWork(t, err)
	grant := &gatewayv1.Grant{PrincipalKind: "user", SubjectId: "owner", Permission: "use.command"}
	_, err = c.SetGrant(ctx, &gatewayv1.SetGrantRequest{Grant: grant, Allowed: true})
	mustWork(t, err)
	return grant
}

type approvedCommandFixture struct {
	workspacev1.UnimplementedApprovedCommandServiceServer
	address     string
	binary      string
	delegation  *auth.Delegation
	invocations atomic.Int32
	canceled    chan struct{}
}

func startApprovedCommandFixture(t *testing.T, worker identity.Actor, token, secret string) *approvedCommandFixture {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	mustWork(t, err)
	creds, err := auth.NewCredentials([]auth.Credential{{Token: token, Principal: worker}})
	mustWork(t, err)
	delegation, err := auth.NewDelegation(secret)
	mustWork(t, err)
	binary, err := os.Executable()
	mustWork(t, err)
	peer := &approvedCommandFixture{address: listener.Addr().String(), delegation: delegation, binary: binary, canceled: make(chan struct{}, 1)}
	server := grpc.NewServer(grpc.UnaryInterceptor(creds.Unary()))
	workspacev1.RegisterApprovedCommandServiceServer(server, peer)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return peer
}

func (p *approvedCommandFixture) InvokeApprovedCommand(ctx context.Context, req *workspacev1.InvokeApprovedCommandRequest) (*workspacev1.InvokeApprovedCommandResponse, error) {
	worker, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	tokens := metadata.ValueFromIncomingContext(ctx, commandDelegationHeader)
	if len(tokens) != 1 || req.GetCommandId() != externalCommandID || req.GetRevision() != externalCommandRevision {
		return nil, status.Error(codes.PermissionDenied, "unapproved invocation")
	}
	owner, err := p.delegation.VerifyCommand(tokens[0], worker, externalCommandID, externalCommandRevision, time.Now())
	if err != nil || owner.SubjectID != "owner" {
		return nil, status.Error(codes.PermissionDenied, "invalid caller delegation")
	}
	if string(req.GetArgumentsJson()) == `{"n":-1}` {
		<-ctx.Done()
		p.canceled <- struct{}{}
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	p.invocations.Add(1)
	cmd := exec.CommandContext(ctx, p.binary, "-test.run=^TestApprovedCommandProcess$", "--", string(req.GetArgumentsJson()))
	result, err := cmd.Output()
	if err != nil {
		return nil, status.Error(codes.Aborted, "approved process failed")
	}
	return &workspacev1.InvokeApprovedCommandResponse{ResultJson: result}, nil
}

func TestApprovedCommandProcess(t *testing.T) {
	if len(os.Args) < 4 || os.Args[len(os.Args)-2] != "--" {
		return
	}
	var input struct{ N int }
	mustWork(t, json.Unmarshal([]byte(os.Args[len(os.Args)-1]), &input))
	_, _ = fmt.Printf(`{"result":%d}`, input.N+2)
	os.Exit(0)
}
