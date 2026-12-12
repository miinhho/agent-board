package integration

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/apptest"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestInstalledManagedCommands(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	const (
		namespace    = "commands"
		image        = "registry.test/command@sha256:0000000000000000000000000000000000000000000000000000000000000000"
		input        = `{"n":40}`
		output       = `{"result":42}`
		objectSchema = `{"type":"object","additionalProperties":false}`
		markerSchema = `{"type":"object","properties":{"marker":{"type":"string"}},"required":["marker"],"additionalProperties":false}`

		providerKeyFile    = "provider-key.json"
		providerFixtureKey = "synthetic-provider-key-never-log"
	)
	var creates, scriptRuns, deletes atomic.Int32
	ca, key := configtest.BootstrapTestCertificate(t, 151, nil, nil, 0)
	providerCert, _ := configtest.BootstrapTestCertificate(t, 156, ca.Leaf, key, x509.ExtKeyUsageServerAuth)
	provider := installedCommandProvider(t, providerCert, image, input, output, providerFixtureKey, &creates, &scriptRuns, &deletes)
	dir := t.TempDir()
	store, admin := openAccessFixture(t, ctx, dir)
	_, err := store.CreateNamespace(ctx, admin, namespace, namespace)
	mustWork(t, err)
	actor := identity.Principal{Kind: identity.User, SubjectID: "command-user"}
	_, err = store.CreatePrincipal(t.Context(), admin, "principal-command-user", actor)
	mustWork(t, err)
	_, err = store.SetAssignment(t.Context(), admin, "assignment-command-user", actor, namespace, access.Operator)
	mustWork(t, err)
	issued, err := store.IssueCredential(ctx, admin, "issue-command-user", actor, func() (access.CredentialSpec, error) {
		return access.CredentialSpec{Label: "command-user"}, nil
	})
	mustWork(t, err)
	authority := store.AuthorityID()
	mustWork(t, store.Close())

	artifactBytes, err := os.ReadFile(filepath.Join("..", "..", "toolruntime", "testdata", "inspection-r1.wasm"))
	mustWork(t, err)
	artifact := catalog.Artifact{Path: "fixture.wasm", SHA256: fmt.Sprintf("%x", sha256.Sum256(artifactBytes)), Runtime: catalog.HandlerRuntime, Handler: "fixed_marker"}
	workspacePolicy := config.ApprovedCommandPolicy{ID: "increment", Revision: "v1", Namespaces: []string{namespace},
		InputSchema:  json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"],"additionalProperties":false}`),
		OutputSchema: json.RawMessage(`{"type":"object","properties":{"result":{"type":"integer"}},"required":["result"],"additionalProperties":false}`)}
	wasmPolicy := config.ApprovedCommandPolicy{ID: "guest", Revision: artifact.Revision(), Namespaces: []string{namespace}, InputSchema: []byte(objectSchema), OutputSchema: []byte(markerSchema)}
	writeJSON := func(v any) []byte {
		t.Helper()
		data, err := json.Marshal(v)
		mustWork(t, err)
		return data
	}
	files := map[string][]byte{
		"root.pem":     []byte(configtest.BootstrapTestCertificatePEM(ca)),
		"fixture.wasm": artifactBytes, providerKeyFile: writeJSON(map[string]string{"origin": provider.URL, "api_key": providerFixtureKey}),
	}
	var addresses [4]string
	var sockets [4]net.Listener
	for i := range sockets {
		sockets[i], err = net.Listen("tcp4", "127.0.0.1:0")
		mustWork(t, err)
		addresses[i] = sockets[i].Addr().String()
		t.Cleanup(func() { _ = sockets[i].Close() })
	}
	for _, socket := range sockets {
		mustWork(t, socket.Close())
	}
	type keyPair struct {
		Cert    string `json:"cert"`
		KeyFile string `json:"key_file"`
	}
	type tlsListener struct {
		GRPC string  `json:"grpc"`
		TLS  keyPair `json:"tls"`
	}
	listener := func(i int, name string) tlsListener {
		cert, private := configtest.BootstrapTestCertificate(t, int64(152+i), ca.Leaf, key, x509.ExtKeyUsageServerAuth)
		pair := keyPair{Cert: name + ".pem", KeyFile: name + "-key.pem"}
		files[pair.Cert] = []byte(configtest.BootstrapTestCertificatePEM(cert))
		files[pair.KeyFile] = configtest.BootstrapTestKey(t, private)
		return tlsListener{GRPC: addresses[i], TLS: pair}
	}
	root, work, gateway, web := listener(0, "access"), listener(1, "workspace"), listener(2, "gateway"), listener(3, "mcp")
	db := func(dir string) map[string]string { return map[string]string{"driver": "sqlite", "data_dir": dir} }
	manifest := map[string]any{
		"version": 1, "roles": []string{"access", "workspace", "gateway"},
		"listeners": map[string]any{"grpc": root.GRPC, "tls": root.TLS, "workspace": work, "gateway": gateway},
		"access":    map[string]any{"authority_id": authority, "database": db("access")},
		"workspace": map[string]any{
			"database":      db("workspace"),
			"create_limits": map[string]any{"approved_images": []string{image}, "max_ttl": "5m"},
			"provider": map[string]any{
				"name": config.WorkspaceProviderName, "origin": provider.URL, "ca": "root.pem", "execd_ca": "root.pem", "api_key_file": providerKeyFile,
				"approved_command_output_complete_on_exit": true,
			},
			"commands": []config.WorkspaceCommandSettings{{Policy: workspacePolicy, Image: image, Argv: []string{"/usr/bin/approved"}}},
		},
		"gateway": map[string]any{
			"database": db("gateway"), "upstream_ca": "root.pem", "http": web,
			"mcp_paths":                  map[string]mcphttp.Route{"/mcp": {Namespace: namespace, VirtualServerID: "tools"}},
			"workspace_command_bindings": []catalog.Binding{{Namespace: namespace, CapabilityID: "workspace-tool", CapabilityRevision: "r1", CommandID: workspacePolicy.ID, CommandRevision: workspacePolicy.Revision}},
			"registered_runtimes":        []config.RegisteredRuntimeSettings{{Namespace: namespace, CapabilityID: "wasm-tool", CapabilityRevision: "r1", Policy: wasmPolicy, Artifact: artifact}},
		},
	}
	files["manifest.json"] = writeJSON(manifest)
	configtest.WriteBootstrapFiles(t, dir, files)
	serving, stop := context.WithCancel(ctx)
	result := make(chan string, 1)
	go func() {
		result <- app.StartManifest(serving, filepath.Join(dir, "manifest.json"), toolruntime.Activate)
	}()
	t.Cleanup(func() {
		stop()
		if got := <-result; got != "" {
			t.Errorf("start: %s", got)
		}
	})

	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	clientTLS := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	dial := func(address string) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		return conn
	}
	client := gatewayv1.NewGatewayServiceClient(dial(gateway.GRPC))
	user := rpcauth.Outgoing(ctx, issued.Bearer)
	assertCode := func(err error, want codes.Code) {
		t.Helper()
		if got := status.Code(err); got != want {
			t.Fatalf("got %v, want %v: %v", got, want, err)
		}
	}
	publish := func(id, revision string, policy config.ApprovedCommandPolicy, want codes.Code) {
		t.Helper()
		_, err := client.PutCapability(user, &gatewayv1.PutCapabilityRequest{Namespace: namespace, Capability: &gatewayv1.Capability{
			Id: id, Revision: revision, Permission: "run.command", Command: &gatewayv1.CommandTarget{Id: policy.ID, Revision: policy.Revision},
			InputSchemaJson: policy.InputSchema, OutputSchemaJson: policy.OutputSchema,
		}}, grpc.WaitForReady(true))
		assertCode(err, want)
	}
	publish("workspace-tool", "r1", workspacePolicy, codes.OK)
	publish("wasm-tool", "r1", wasmPolicy, codes.OK)
	publish("workspace-tool", "r2", workspacePolicy, codes.InvalidArgument)
	publish("unapproved-tool", "r1", workspacePolicy, codes.InvalidArgument)
	publish("wasm-tool", "r2", wasmPolicy, codes.InvalidArgument)
	publish("workspace-tool", "r1", wasmPolicy, codes.InvalidArgument)

	_, err = client.PutVirtualServer(user, &gatewayv1.PutVirtualServerRequest{Namespace: namespace, VirtualServer: &gatewayv1.VirtualServer{Id: "tools", Tools: []*gatewayv1.ToolBinding{
		{Alias: "increment", CapabilityId: "workspace-tool", Revision: "r1"}, {Alias: "marker", CapabilityId: "wasm-tool", Revision: "r1"},
	}}})
	mustWork(t, err)
	invoke := func(id, args string, want codes.Code, output string) {
		t.Helper()
		response, err := client.InvokeCapability(user, &gatewayv1.InvokeCapabilityRequest{Namespace: namespace, CapabilityId: id, Revision: "r1", InputJson: []byte(args)})
		assertCode(err, want)
		if want == codes.OK && (response.GetFailed() || string(response.GetOutputJson()) != output) {
			t.Fatalf("invoke %s: unexpected result %v", id, response)
		}
	}
	invoke("workspace-tool", input, codes.NotFound, "")
	invoke("wasm-tool", `{}`, codes.NotFound, "")
	_, err = workspacev1.NewApprovedCommandServiceClient(dial(work.GRPC)).InvokeApprovedCommand(user, &workspacev1.InvokeApprovedCommandRequest{
		Namespace: namespace, CommandId: workspacePolicy.ID, Revision: workspacePolicy.Revision, ArgumentsJson: []byte(input),
	}, grpc.WaitForReady(true))
	assertCode(err, codes.Unimplemented)
	if creates.Load() != 0 {
		t.Fatal("denied commands reached the provider")
	}
	_, err = client.SetGrant(user, &gatewayv1.SetGrantRequest{Namespace: namespace, Allowed: true, Grant: &gatewayv1.Grant{
		PrincipalKind: "user", SubjectId: actor.SubjectID, Permission: "run.command",
	}})
	mustWork(t, err)
	invoke("workspace-tool", input, codes.OK, output)
	invoke("wasm-tool", `{}`, codes.OK, `{"marker":"r1"}`)

	httpTransport := &http.Transport{TLSClientConfig: clientTLS}
	t.Cleanup(httpTransport.CloseIdleConnections)
	authenticated := &apptest.BearerTransport{Base: httpTransport, Bearer: issued.Bearer}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "installed-command-caller"}, nil).Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint: "https://" + web.GRPC + "/mcp", HTTPClient: &http.Client{Transport: authenticated}, DisableStandaloneSSE: true,
	}, nil)
	mustWork(t, err)
	t.Cleanup(func() { _ = session.Close() })
	for _, tc := range []struct{ alias, input, output string }{{"increment", input, output}, {"marker", `{}`, `{"marker":"r1"}`}} {
		response, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tc.alias, Arguments: json.RawMessage(tc.input)})
		mustWork(t, err)
		if data := writeJSON(response.StructuredContent); response.IsError || string(data) != tc.output {
			t.Fatalf("MCP %s: unexpected output %s", tc.alias, data)
		}
	}
	management := accessv1.NewAccessManagementServiceClient(dial(root.GRPC))
	adminCtx := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, admin), grpctransport.AuthorityIDHeader, authority)
	_, err = management.RevokeCredential(adminCtx, &accessv1.RevokeCredentialRequest{RequestId: "revoke-command-user", Principal: &accessv1.PrincipalKey{
		Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_USER, SubjectId: actor.SubjectID,
	}, CredentialId: issued.Receipt.Event.Result.Credential.ID})
	mustWork(t, err)
	invoke("workspace-tool", input, codes.Unauthenticated, "")
	invoke("wasm-tool", `{}`, codes.Unauthenticated, "")
	for _, alias := range []string{"increment", "marker"} {
		authenticated.Status.Store(0)
		_, err := session.CallTool(ctx, &mcp.CallToolParams{Name: alias})
		if err == nil || authenticated.Status.Load() != http.StatusUnauthorized {
			t.Fatalf("revoked MCP caller for %s: status %d, err %v", alias, authenticated.Status.Load(), err)
		}
	}
	if creates.Load() != 2 || scriptRuns.Load() != 2 || deletes.Load() != 2 {
		t.Fatalf("Workspace dispatches: creates=%d runs=%d deletes=%d, want two complete invocations", creates.Load(), scriptRuns.Load(), deletes.Load())
	}
}

func installedCommandProvider(t *testing.T, cert tls.Certificate, image, input, output, providerKey string, creates, runs, deletes *atomic.Int32) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		creates.Add(1)
		var create struct{ Image struct{ URI string } }
		if err := json.NewDecoder(r.Body).Decode(&create); err != nil || create.Image.URI != image || r.Header.Get("OPEN-SANDBOX-API-KEY") != providerKey {
			t.Error("Workspace did not use the explicitly pinned image and deployed provider key")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "private", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Minute)})
	})
	mux.HandleFunc("GET /v1/sandboxes/private/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"endpoint": "https://" + r.Host + "/execd", "headers": map[string]string{"X-Execd-Access-Token": "private-execd-fixture"}})
	})
	mux.HandleFunc("GET /execd/ping", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		runs.Add(1)
		var command struct{ Argv []string }
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil || strings.Join(command.Argv, "\x00") != "/usr/bin/approved\x00"+input {
			t.Errorf("execd received wrong literal args: %v, %v", command.Argv, err)
		}
		if r.Header.Get("X-Execd-Access-Token") != "private-execd-fixture" || r.Header.Get("OPEN-SANDBOX-API-KEY") != "" || r.Header.Get("Authorization") != "" {
			t.Error("execd received missing or mis-scoped credentials")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, "{\"type\":\"stdout\",\"text\":%q}\n\n{\"type\":\"execution_complete\",\"exit_code\":0}\n\n", output)
		w.(http.Flusher).Flush()
		// Model an execd that does not send EOF until after the client leaves.
		<-r.Context().Done()
	})
	mux.HandleFunc("DELETE /v1/sandboxes/private", func(w http.ResponseWriter, _ *http.Request) {
		deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	provider := httptest.NewUnstartedServer(mux)
	provider.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	provider.StartTLS()
	t.Cleanup(provider.Close)
	return provider
}
