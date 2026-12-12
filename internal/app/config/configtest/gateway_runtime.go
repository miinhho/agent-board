package configtest

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
)

func GatewayRuntimeWASM() []byte {
	// A valid CLI module whose start section runs unreachable. Even instantiating
	// the guest (not just calling its exported entry point) would fail preflight.
	return []byte{
		0, 'a', 's', 'm', 1, 0, 0, 0,
		1, 4, 1, 0x60, 0, 0, // Type: () -> ().
		3, 2, 1, 0, // Function: type 0.
		5, 3, 1, 0, 1, // Memory: one page.
		7, 19, 2, 6, 'm', 'e', 'm', 'o', 'r', 'y', 2, 0, 6, '_', 's', 't', 'a', 'r', 't', 0, 0,
		8, 1, 0, // Start: function 0.
		10, 5, 1, 3, 0, 0, 0x0b, // Body: no locals; unreachable; end.
	}
}

type GatewayRuntimeOptions struct {
	Source                                     []byte
	ArtifactPath, Digest, Timeout              string
	GrantRevision, GrantDestination, GrantFile string
	ShadowedByWorkspace                        bool
}

func WriteGatewayRuntimeManifest(t *testing.T, options GatewayRuntimeOptions) string {
	t.Helper()
	dir := t.TempDir()
	ca, signer := BootstrapTestCertificate(t, 1, nil, nil, 0)
	accessLeaf, accessKey := BootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	gatewayLeaf, gatewayKey := BootstrapTestCertificate(t, 3, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	workspaceLeaf, workspaceKey := BootstrapTestCertificate(t, 4, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	WriteBootstrapFiles(t, dir, map[string][]byte{
		"trust/ca.pem":      []byte(BootstrapTestCertificatePEM(ca)),
		"access.pem":        []byte(BootstrapTestCertificatePEM(accessLeaf)),
		"access-key.pem":    BootstrapTestKey(t, accessKey),
		"gateway.pem":       []byte(BootstrapTestCertificatePEM(gatewayLeaf)),
		"gateway-key.pem":   BootstrapTestKey(t, gatewayKey),
		"workspace.pem":     []byte(BootstrapTestCertificatePEM(workspaceLeaf)),
		"workspace-key.pem": BootstrapTestKey(t, workspaceKey),
		"keys/provider":     []byte(`{"origin":"https://provider.test","api_key":"synthetic-provider-key"}`),
		"keys/automation":   []byte("synthetic-manifest-broker-automation-token\r\n"),
		"keys/oversize":     bytes.Repeat([]byte{'a'}, 8193),
	})

	source := options.Source
	if source == nil {
		source = GatewayRuntimeWASM()
	}
	artifact := catalog.Artifact{
		Path: cmp.Or(options.ArtifactPath, "wasm/catalog.wasm"), SHA256: cmp.Or(options.Digest, fmt.Sprintf("%x", sha256.Sum256(source))),
		Runtime: catalog.CLIRuntime, Handler: "_start", Credential: "catalog-read",
	}
	item := config.RegisteredRuntimeSettings{
		Namespace: "bookshop", CapabilityID: "catalog", CapabilityRevision: "v1", Artifact: artifact, Timeout: options.Timeout,
		Policy: config.ApprovedCommandPolicy{ID: "run-catalog", Revision: artifact.Revision(), Namespaces: []string{"bookshop"},
			InputSchema: json.RawMessage(`{"type":"object"}`), OutputSchema: json.RawMessage(`{"type":"object"}`)},
	}
	binding := catalog.Binding{Namespace: item.Namespace, CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision,
		CommandID: item.Policy.ID, CommandRevision: item.Policy.Revision}
	grant := catalog.Grant{
		Binding: binding, Subjects: []catalog.Subject{{User: "reader"}},
		Destination: cmp.Or(options.GrantDestination, "https://catalog.test/inventory"), TokenFile: cmp.Or(options.GrantFile, "keys/automation"),
	}
	grant.Binding.CapabilityRevision = cmp.Or(options.GrantRevision, binding.CapabilityRevision)
	gateway := map[string]any{
		"database":            map[string]string{"driver": "sqlite", "data_dir": "gateway-state"},
		"upstream_ca":         "trust/ca.pem",
		"registered_runtimes": []config.RegisteredRuntimeSettings{item},
		"runtime_credentials": map[string]catalog.Grant{item.Artifact.Credential: grant},
	}
	workspace := map[string]any{
		"database":      map[string]string{"driver": "sqlite", "data_dir": "workspace-state"},
		"create_limits": map[string]any{"approved_images": []string{"sandbox:test"}, "max_ttl": "10m"},
		"provider": map[string]string{"name": config.WorkspaceProviderName, "origin": "https://provider.test",
			"ca": "trust/ca.pem", "execd_ca": "trust/ca.pem", "api_key_file": "keys/provider"},
	}
	if options.ShadowedByWorkspace {
		workspace["commands"] = []config.WorkspaceCommandSettings{{
			Policy: item.Policy, Image: "sandbox@sha256:" + fmt.Sprintf("%064x", 1), Argv: []string{"/bin/true"},
		}}
	}
	workspaceJSON, err := json.Marshal(workspace)
	MustWork(t, err)
	gatewayJSON, err := json.Marshal(gateway)
	MustWork(t, err)
	manifest := fmt.Sprintf(`{"version":1,"roles":["access","gateway","workspace"],"listeners":{
		"grpc":"127.0.0.1:0","tls":{"cert":"access.pem","key_file":"access-key.pem"},
		"gateway":{"grpc":"127.0.0.1:0","tls":{"cert":"gateway.pem","key_file":"gateway-key.pem"}},
		"workspace":{"grpc":"127.0.0.1:0","tls":{"cert":"workspace.pem","key_file":"workspace-key.pem"}}},
		"access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"access-state"}},"gateway":%s,"workspace":%s}`, TestAuthorityID, gatewayJSON, workspaceJSON)
	WriteBootstrapFiles(t, dir, map[string][]byte{"deployment.json": []byte(manifest), "wasm/catalog.wasm": source})
	return filepath.Join(dir, "deployment.json")
}

func AssertGatewayRuntimeStateUntouched(t *testing.T, manifestPath string) {
	t.Helper()
	dir := filepath.Dir(manifestPath)
	for _, path := range []string{"gateway-state", "access-state", "workspace-state"} {
		if _, err := os.Stat(filepath.Join(dir, path)); !os.IsNotExist(err) {
			t.Fatalf("preflight touched state: %v", err)
		}
	}
}
