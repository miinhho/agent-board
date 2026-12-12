package manifest

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestBootstrapRegisteredRuntimeTopology(t *testing.T) {
	path := configtest.WriteGatewayRuntimeManifest(t, configtest.GatewayRuntimeOptions{})
	dir := filepath.Dir(path)
	raw, err := os.ReadFile(path)
	mustWork(t, err)
	var joined map[string]any
	mustWork(t, json.Unmarshal(raw, &joined))
	gateway := joined["gateway"].(map[string]any)
	workspace := joined["workspace"].(map[string]any)
	listeners := joined["listeners"].(map[string]any)
	runtimes := gateway["registered_runtimes"].([]any)
	item := runtimes[0].(map[string]any)
	artifact := item["artifact"].(map[string]any)
	route := map[string]any{"namespace": item["namespace"], "policy": item["policy"],
		"capability_id": item["capability_id"], "capability_revision": item["capability_revision"],
		"mode": artifact["runtime"], "digest": artifact["sha256"], "subjects": []string{"reader"}}

	ca, signer := bootstrapTestCertificate(t, 101, nil, nil, 0)
	client, clientKey := bootstrapTestCertificate(t, 102, ca.Leaf, signer, x509.ExtKeyUsageClientAuth)
	receiver, receiverKey := bootstrapTestCertificate(t, 103, ca.Leaf, signer, x509.ExtKeyUsageServerAuth, "workspace.test")
	const workload = "gateway-runtime"
	grant, err := json.Marshal(bootstrapGrantKey{Purpose: registeredGrantPurpose, AuthorityID: configtest.TestAuthorityID, Key: bytes.Repeat([]byte{9}, 32)})
	mustWork(t, err)
	bearer, err := json.Marshal(map[string]string{"authority_id": configtest.TestAuthorityID, "workload_id": workload, "bearer": "synthetic-gateway-workload-token"})
	mustWork(t, err)
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{
		"registered-ca.pem":           []byte(configtest.BootstrapTestCertificatePEM(ca)),
		"registered-client.pem":       []byte(configtest.BootstrapTestCertificatePEM(client)),
		"registered-client-key.pem":   configtest.BootstrapTestKey(t, clientKey),
		"registered-receiver.pem":     []byte(configtest.BootstrapTestCertificatePEM(receiver)),
		"registered-receiver-key.pem": configtest.BootstrapTestKey(t, receiverKey),
		"keys/registered-grant":       grant, "keys/registered-bearer": bearer,
	})
	workspace["registered_listener"] = map[string]any{
		"receiver": map[string]any{"grpc": "127.0.0.1:7443", "tls": bootstrapKeyPair{Cert: "registered-receiver.pem", KeyFile: "registered-receiver-key.pem"},
			"client_ca": "registered-ca.pem", "client_cert": "registered-client.pem"},
		"workload_id": workload, "grant_key_file": "keys/registered-grant", "registered_runtimes": runtimes, "runtime_credentials": gateway["runtime_credentials"],
	}
	workspaceDoc := map[string]any{"version": joined["version"], "access": joined["access"], "roles": []string{"access", "workspace"}, "workspace": workspace,
		"listeners": map[string]any{"grpc": listeners["grpc"], "tls": listeners["tls"], "workspace": listeners["workspace"]}}
	gatewayDoc := map[string]any{"version": joined["version"], "access": joined["access"], "roles": []string{"access", "gateway"}, "gateway": gateway,
		"listeners": map[string]any{"grpc": listeners["grpc"], "tls": listeners["tls"], "gateway": listeners["gateway"]}}
	write := func(doc map[string]any) {
		t.Helper()
		data, err := json.Marshal(doc)
		mustWork(t, err)
		mustWork(t, os.WriteFile(path, data, 0600))
	}
	assertRejected := func(doc map[string]any) {
		t.Helper()
		write(doc)
		if _, err := Prepare(path); FailureCategory(err) != "manifest-invalid" {
			t.Fatalf("expected topology rejection before preflight, got %v", err)
		}
	}
	assertRejected(joined)     // Joined cannot expose a competing split receiver.
	assertRejected(gatewayDoc) // Legacy artifact settings cannot replace a missing Workspace.
	legacyGrants := gateway["runtime_credentials"]
	gateway["registered_runtimes"], gateway["runtime_credentials"] = []any{}, map[string]any{}
	write(gatewayDoc)
	if _, err := Prepare(path); err != nil {
		t.Fatalf("Gateway without a runtime must not require Workspace: %v", err)
	}
	gateway["registered_runtimes"], gateway["runtime_credentials"] = runtimes, legacyGrants
	splitListener := workspace["registered_listener"]
	delete(workspace, "registered_listener")
	workspace["commands"] = []any{map[string]any{
		"policy": item["policy"], "image": "test.invalid/image@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		"argv": []string{"approved"},
	}}
	write(joined)
	if _, err := Prepare(path); err != nil {
		t.Fatalf("an unbound Workspace command must not shadow a joined runtime: %v", err)
	}
	policy := item["policy"].(map[string]any)
	gateway["workspace_command_bindings"] = []any{map[string]any{
		"namespace": item["namespace"], "capability_id": item["capability_id"], "capability_revision": item["capability_revision"],
		"command_id": policy["id"], "command_revision": policy["revision"],
	}}
	assertRejected(joined)
	delete(gateway, "workspace_command_bindings")
	workspace["registered_listener"] = splitListener
	write(workspaceDoc)
	workspaceReady, err := Prepare(path)
	mustWork(t, err)
	if workspaceReady.RegisteredWorkspace == nil || workspaceReady.RegisteredWorkspace.Receiver == nil ||
		!workspaceReady.RegisteredWorkspace.Receiver.Client.Equal(client.Leaf) || len(workspaceReady.Runtimes) != 1 {
		t.Fatal("Workspace did not prepare the pinned receiver and local artifact")
	}
	mustWork(t, os.Remove(filepath.Join(dir, artifact["path"].(string))))
	delete(gateway, "registered_runtimes")
	delete(gateway, "runtime_credentials")
	gateway["registered_workspace"] = map[string]any{
		"peer":        bootstrapPeerManifest{Address: "tls://workspace.test:7443", CA: "registered-ca.pem", ServerCert: "registered-receiver.pem"},
		"tls":         bootstrapKeyPair{Cert: "registered-client.pem", KeyFile: "registered-client-key.pem"},
		"workload_id": workload, "bearer_file": "keys/registered-bearer", "grant_key_file": "keys/registered-grant", "routes": []any{route},
	}
	write(gatewayDoc)
	gatewayReady, err := Prepare(path)
	mustWork(t, err)
	remote := gatewayReady.RegisteredGateway
	if remote == nil || len(remote.Routes) != 1 || len(gatewayReady.Runtimes) != 0 || remote.Routes[0].Pin != workspaceReady.Runtimes[0].RegisteredRoute.Pin {
		t.Fatal("Gateway did not prepare the exact route without the artifact")
	}
	reader := identity.Actor{Namespace: "bookshop", Principal: identity.Principal{Kind: identity.User, SubjectID: "reader"}}
	other := reader
	other.SubjectID = "other"
	for _, permits := range []func(identity.Actor) bool{remote.Routes[0].Permits, workspaceReady.Runtimes[0].RegisteredRoute.Permits} {
		if !permits(reader) || permits(other) {
			t.Fatal("route did not preserve the permitted subject")
		}
	}
	route["subjects"] = []string{}
	assertRejected(gatewayDoc)
	delete(route, "subjects")
	route["digest"] = "mismatched-format"
	assertRejected(gatewayDoc)
	configtest.AssertGatewayRuntimeStateUntouched(t, path)
}
