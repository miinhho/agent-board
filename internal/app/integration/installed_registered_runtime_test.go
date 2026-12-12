package integration

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

const (
	registeredManifestEnv = "AGENT_BOARD_TEST_REGISTERED_RUNTIME_MANIFEST"
	spinEntry             = "registered guest entered: spin\n"
)

func TestInstalledSplitRegisteredRuntime(t *testing.T) {
	if path := os.Getenv(registeredManifestEnv); path != "" {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { _, _ = io.Copy(io.Discard, os.Stdin); cancel() }()
		var activate catalog.Activator
		if os.Getenv(registeredManifestEnv+"_ENGINE") == "1" {
			activate = func(ctx context.Context, registration *catalog.Registration, _ func(catalog.Binding)) (catalog.Program, error) {
				return toolruntime.Activate(ctx, registration, func(binding catalog.Binding) {
					if binding.CapabilityID == "spin" {
						_, _ = io.WriteString(os.Stdout, spinEntry)
					}
				})
			}
		}
		if failure := app.StartManifest(ctx, path, activate); failure != "" {
			t.Fatalf("start registered runtime manifest: %s", failure)
		}
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	const ns, workerID = "commands", "registered-gateway"
	f := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, f.dir)
	createInstalledNamespaces(t, ctx, store, admin, ns)
	user := addInstalledPrincipal(t, ctx, store, admin, "operator", identity.User, ns, access.Operator)
	excluded := addInstalledPrincipal(t, ctx, store, admin, "excluded", identity.User, ns, access.Member)
	excludedBearer := issueInstalledBearer(t, ctx, store, admin, "excluded-runtime", excluded)
	worker := addInstalledPrincipal(t, ctx, store, admin, workerID, identity.Workload, ns, access.Member)
	workerBearer := issueInstalledBearer(t, ctx, store, admin, "runtime-workload", worker)
	issue := func(label string) access.Issuance {
		t.Helper()
		issued, err := store.IssueCredential(ctx, admin, label, user, func() (access.CredentialSpec, error) { return access.CredentialSpec{Label: label}, nil })
		mustWork(t, err)
		return issued
	}
	original, other := issue("original"), issue("other")
	authority := store.AuthorityID()
	mustWork(t, store.Close())

	accessRPC, gatewayRPC, workspaceRPC := f.listener("access"), f.listener("gateway"), f.listener("workspace")
	decisions, handoff := f.peer("workspace-access"), f.peer("registered-runtime")
	_, workspace := f.workspaceProvider(func(*http.ServeMux) {})
	artifactBytes, err := os.ReadFile(filepath.Join("..", "..", "toolruntime", "testdata", "handler.wasm"))
	mustWork(t, err)
	configtest.WriteBootstrapFiles(t, f.dir, map[string][]byte{"guest.wasm": artifactBytes, "broker-token": []byte("synthetic-runtime-broker-fixture-token")})
	runtimeCredentials := make(map[string]catalog.Grant, 1)
	var runtimeSettings []config.RegisteredRuntimeSettings
	var projections []config.RegisteredRouteSettings
	pins := map[string]command.RegisteredPin{}
	for _, handler := range []string{"echo", "spin"} {
		artifact := catalog.Artifact{Path: "guest.wasm", Runtime: catalog.HandlerRuntime, Handler: handler, SHA256: fmt.Sprintf("%x", sha256.Sum256(artifactBytes))}
		var subjects []string
		if handler == "echo" {
			artifact.Credential = "echo-broker"
			subjects = []string{user.SubjectID}
			runtimeCredentials[artifact.Credential] = catalog.Grant{
				Binding:  catalog.Binding{Namespace: ns, CapabilityID: handler, CapabilityRevision: "r1", CommandID: handler, CommandRevision: artifact.Revision()},
				Subjects: []catalog.Subject{{User: user.SubjectID}}, Destination: "https://unused.example/echo", TokenFile: "broker-token",
			}
		}
		policy := config.ApprovedCommandPolicy{ID: handler, Revision: artifact.Revision(), Namespaces: []string{ns},
			InputSchema: json.RawMessage(`{"type":"object"}`), OutputSchema: json.RawMessage(`{"type":"object"}`)}
		runtimeSettings = append(runtimeSettings, config.RegisteredRuntimeSettings{Namespace: ns, CapabilityID: handler, CapabilityRevision: "r1", Artifact: artifact, Policy: policy, Timeout: "5s"})
		projections = append(projections, config.RegisteredRouteSettings{Namespace: ns, CapabilityID: handler, CapabilityRevision: "r1", Policy: policy, Mode: artifact.Runtime, Digest: artifact.SHA256, Subjects: subjects})
		pins[handler] = command.RegisteredPin{Namespace: ns, CapabilityID: handler, CapabilityRevision: "r1", CommandID: handler, CommandRevision: policy.Revision, Mode: artifact.Runtime, Digest: artifact.SHA256}
	}
	key := bytes.Repeat([]byte{29}, 32)
	f.writeJSON("registered-key.json", installedFields{"authority_id": authority, "purpose": "registered_runtime", "key": key})
	f.writeJSON("registered-bearer.json", installedFields{"authority_id": authority, "workload_id": workerID, "bearer": workerBearer})
	gatewayDoc := installedAccessDocument(authority, accessRPC)
	gatewayDoc.Roles = append(gatewayDoc.Roles, "gateway")
	gatewayDoc.Access["workspace_decision"], gatewayDoc.Listeners["gateway"] = decisions.listenerFields(), gatewayRPC
	gatewayDoc.Gateway = installedFields{"database": installedDatabase("gateway"), "upstream_ca": installedRootFile,
		"registered_workspace": installedFields{"peer": handoff.targetFields(), "tls": handoff.client, "workload_id": workerID, "bearer_file": "registered-bearer.json", "grant_key_file": "registered-key.json", "routes": projections}}
	workspaceDoc := newInstalledDocument(workspaceRPC, decisions.accessFields(authority, "workspace"), "workspace")
	workspaceDoc.Workspace = workspace
	workspace["registered_listener"] = installedFields{"receiver": handoff.listenerFields(), "workload_id": workerID, "grant_key_file": "registered-key.json",
		"registered_runtimes": runtimeSettings, "runtime_credentials": runtimeCredentials}
	gatewayPath, workspacePath := f.writeJSON("gateway-runtime.json", gatewayDoc), f.writeJSON("workspace-runtime.json", workspaceDoc)
	for _, socket := range f.sockets {
		mustWork(t, socket.Close())
	}
	f.sockets = nil
	startRegisteredManifestProcess(t, ctx, gatewayPath, false)
	stopWorkspace, spinEntered := startRegisteredManifestProcess(t, ctx, workspacePath, true)
	gateway := gatewayv1.NewGatewayServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, f.clientTLS()))
	accessClient := accessv1.NewAccessManagementServiceClient(dialInstalledRPC(t, accessRPC.GRPC, f.clientTLS()))
	workspaceClient := workspacev1.NewWorkspaceServiceClient(dialInstalledRPC(t, workspaceRPC.GRPC, f.clientTLS()))
	originalCtx, otherCtx := rpcauth.Outgoing(ctx, original.Bearer), rpcauth.Outgoing(ctx, other.Bearer)
	awaitWorkspace := func() {
		t.Helper()
		call, cancel := context.WithTimeout(otherCtx, 5*time.Second)
		defer cancel()
		_, err := workspaceClient.ListWorkspaces(call, &workspacev1.ListWorkspacesRequest{Namespace: ns}, grpc.WaitForReady(true))
		mustWork(t, err)
	}
	awaitWorkspace()
	for _, setting := range runtimeSettings {
		_, err := gateway.PutCapability(otherCtx, &gatewayv1.PutCapabilityRequest{Namespace: ns, Capability: &gatewayv1.Capability{
			Id: setting.CapabilityID, Revision: "r1", Permission: "run.command", Command: &gatewayv1.CommandTarget{Id: setting.Policy.ID, Revision: setting.Policy.Revision},
			InputSchemaJson: setting.Policy.InputSchema, OutputSchemaJson: setting.Policy.OutputSchema,
		}}, grpc.WaitForReady(true))
		mustWork(t, err)
	}
	for _, subject := range []identity.Principal{user, excluded} {
		_, err = gateway.SetGrant(otherCtx, &gatewayv1.SetGrantRequest{Namespace: ns, Allowed: true, Grant: &gatewayv1.Grant{PrincipalKind: "user", SubjectId: subject.SubjectID, Permission: "run.command"}})
		mustWork(t, err)
	}
	_, err = gateway.PutVirtualServer(otherCtx, &gatewayv1.PutVirtualServerRequest{Namespace: ns, VirtualServer: &gatewayv1.VirtualServer{
		Id: "tools", Tools: []*gatewayv1.ToolBinding{{Alias: "echo", CapabilityId: "echo", Revision: "r1"}, {Alias: "spin", CapabilityId: "spin", Revision: "r1"}},
	}})
	mustWork(t, err)
	excludedCtx := rpcauth.Outgoing(ctx, excludedBearer)
	visible, err := gateway.ListTools(excludedCtx, &gatewayv1.ListToolsRequest{Namespace: ns, VirtualServerId: "tools"})
	mustWork(t, err)
	if tools := visible.GetTools(); len(tools) != 1 || tools[0].GetAlias() != "spin" {
		t.Fatalf("broker-excluded user should see only the unrestricted tool: %v", tools)
	}
	_, err = gateway.InvokeCapability(excludedCtx, &gatewayv1.InvokeCapabilityRequest{Namespace: ns, CapabilityId: "echo", Revision: "r1", InputJson: []byte(`[]`)})
	assertInstalledRPCCode(t, err, codes.NotFound)
	invoke := func(call context.Context, capability string) (*gatewayv1.InvokeCapabilityResponse, error) {
		return gateway.InvokeCapability(call, &gatewayv1.InvokeCapabilityRequest{Namespace: ns, CapabilityId: capability, Revision: "r1", InputJson: []byte(`{"n":42}`)})
	}
	assertEcho := func(call context.Context) {
		t.Helper()
		out, err := invoke(call, "echo")
		mustWork(t, err)
		if out.GetFailed() || string(out.GetOutputJson()) != `{"n":42}` {
			t.Fatalf("unexpected Workspace result: %v", out)
		}
	}
	assertEcho(originalCtx)
	grant, err := auth.NewRegisteredRuntimeGrant(authority, key)
	mustWork(t, err)
	direct, err := grpctransport.NewRegisteredRuntimeClient(dialInstalledRPC(t, handoff.server.GRPC, f.peerClientTLS(handoff)), grant, workerID, func(context.Context) (string, error) { return workerBearer, nil })
	mustWork(t, err)
	actor := identity.Actor{Namespace: ns, Principal: user}
	originID, otherID := original.Receipt.Event.Result.Credential.ID, other.Receipt.Event.Result.Credential.ID
	_, err = direct.Invoke(ctx, actor, originID, pins["echo"], []byte(`{}`))
	mustWork(t, err)
	_, err = accessClient.RevokeCredential(installedAdminContext(ctx, admin, authority), &accessv1.RevokeCredentialRequest{RequestId: "revoke-origin",
		Principal: &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_USER, SubjectId: user.SubjectID}, CredentialId: originID})
	mustWork(t, err)
	if _, err := direct.Invoke(ctx, actor, originID, pins["echo"], []byte(`{}`)); !errors.Is(err, command.ErrRegisteredDenied) {
		t.Fatalf("receiver accepted revoked origin while same user held another credential: %v", err)
	}
	_, err = direct.Invoke(ctx, actor, otherID, pins["echo"], []byte(`{}`))
	mustWork(t, err)

	checkRegistry := func() time.Duration {
		t.Helper()
		call, cancel := context.WithTimeout(otherCtx, 750*time.Millisecond)
		defer cancel()
		started := time.Now()
		for range 8 {
			if _, err := gateway.ListCapabilities(call, &gatewayv1.ListCapabilitiesRequest{Namespace: ns}); err != nil {
				t.Fatalf("unrelated Gateway registry call: %v", err)
			}
		}
		return time.Since(started)
	}
	unloaded := checkRegistry()

	const guestSlots = 4
	const overloaded = `"approved command capacity exhausted"`
	type spinResult struct {
		output []byte
		err    error
	}
	startSpins := func(call context.Context, count int, retryOverload bool) <-chan spinResult {
		done := make(chan spinResult, count)
		for range count {
			go func() {
				for {
					out, err := invoke(call, "spin")
					if !retryOverload || err != nil || string(out.GetOutputJson()) != overloaded {
						done <- spinResult{out.GetOutputJson(), err}
						return
					}
					select {
					case <-call.Done():
					case <-time.After(10 * time.Millisecond):
					}
				}
			}()
		}
		return done
	}
	awaitGuestEntries := func(done <-chan spinResult, deadline <-chan time.Time) {
		t.Helper()
		for range guestSlots {
			select {
			case <-spinEntered:
			case result := <-done:
				t.Fatalf("guest finished before all Workspace instances reached entry: %s %v", result.output, result.err)
			case <-deadline:
				t.Fatal("Workspace did not enter all guest instances")
			}
		}
	}
	cancelSpins := func(cancel context.CancelFunc, done <-chan spinResult) {
		t.Helper()
		cancel()
		for range guestSlots {
			select {
			case result := <-done:
				assertInstalledRPCCode(t, result.err, codes.Canceled)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	spinCtx, stopSpin := context.WithCancel(otherCtx)
	defer stopSpin()
	spinDone := startSpins(spinCtx, guestSlots+1, false)
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	select {
	case done := <-spinDone:
		if done.err != nil || string(done.output) != overloaded {
			t.Fatalf("Workspace did not reject excess guest work: %s %v", done.output, done.err)
		}
	case <-deadline.C:
		t.Fatal("Workspace did not report CPU guest saturation")
	}
	awaitGuestEntries(spinDone, deadline.C)
	loaded := checkRegistry()
	t.Logf("8 Gateway registry requests: idle %s; four Workspace spin guests %s", unloaded, loaded)
	// Relative guard with slack for short samples on a shared test host.
	if loaded > 3*unloaded+40*time.Millisecond {
		t.Fatalf("Gateway registry slowed during Workspace guest CPU load: idle %s, loaded %s", unloaded, loaded)
	}
	select {
	case done := <-spinDone:
		t.Fatalf("guest ended before unrelated Gateway request completed: %s %v", done.output, done.err)
	default:
	}
	// Refill every slot in the same Workspace, before the first guest deadline.
	const recoveryLimit = time.Second
	recoveryStarted := time.Now()
	recoveryDeadline := time.NewTimer(recoveryLimit)
	defer recoveryDeadline.Stop()
	cancelSpins(stopSpin, spinDone)
	replacements, stopReplacements := context.WithCancel(otherCtx)
	defer stopReplacements()
	replacementDone := startSpins(replacements, guestSlots, true)
	awaitGuestEntries(replacementDone, recoveryDeadline.C)
	if time.Since(recoveryStarted) >= recoveryLimit {
		t.Fatal("Workspace did not release every canceled guest slot promptly")
	}
	cancelSpins(stopReplacements, replacementDone)
	stopWorkspace()
	out, err := invoke(otherCtx, "echo")
	mustWork(t, err)
	if !out.GetFailed() || string(out.GetOutputJson()) != `"approved command unavailable"` {
		t.Fatalf("Workspace outage did not fail closed: %v", out)
	}
	startRegisteredManifestProcess(t, ctx, workspacePath, true)
	awaitWorkspace()
	assertEcho(otherCtx)
}

func startRegisteredManifestProcess(t *testing.T, ctx context.Context, path string, workspace bool) (func(), <-chan struct{}) {
	t.Helper()
	binary, err := os.Executable()
	mustWork(t, err)
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestInstalledSplitRegisteredRuntime$")
	engine := "0"
	if workspace {
		engine = "1"
	}
	cmd.Env = append(cmd.Environ(), registeredManifestEnv+"="+path, registeredManifestEnv+"_ENGINE="+engine, "GOMAXPROCS=2", "OTEL_SDK_DISABLED=true")
	output := &registeredProcessOutput{entered: make(chan struct{}, 4)}
	cmd.Stdout, cmd.Stderr = output, output
	in, err := cmd.StdinPipe()
	mustWork(t, err)
	mustWork(t, cmd.Start())
	stop := sync.OnceFunc(func() {
		if err := errors.Join(in.Close(), cmd.Wait()); err != nil {
			t.Errorf("manifest %s: %v\n%s", filepath.Base(path), err, output.buffer.String())
		}
	})
	t.Cleanup(stop)
	return stop, output.entered
}

type registeredProcessOutput struct {
	buffer  bytes.Buffer
	entered chan struct{}
	count   int
}

func (o *registeredProcessOutput) Write(p []byte) (int, error) {
	n, err := o.buffer.Write(p)
	for total := bytes.Count(o.buffer.Bytes(), []byte(spinEntry)); o.count < total; o.count++ {
		select {
		case o.entered <- struct{}{}:
		default:
		}
	}
	return n, err
}
