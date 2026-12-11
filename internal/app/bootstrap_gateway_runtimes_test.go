package app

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

	"github.com/miinhho/agent-board/internal/toolruntime"
)

func TestBootstrapGatewayRuntimePreflight(t *testing.T) {
	dir := t.TempDir()
	ca, signer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	accessLeaf, accessKey := bootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	gatewayLeaf, gatewayKey := bootstrapTestCertificate(t, 3, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	writeBootstrapFiles(t, dir, map[string][]byte{
		"trust/ca.pem":    []byte(bootstrapTestCertificatePEM(ca)),
		"access.pem":      []byte(bootstrapTestCertificatePEM(accessLeaf)),
		"access-key.pem":  bootstrapTestKey(t, accessKey),
		"gateway.pem":     []byte(bootstrapTestCertificatePEM(gatewayLeaf)),
		"gateway-key.pem": bootstrapTestKey(t, gatewayKey),
		"keys/automation": []byte("synthetic-manifest-broker-automation-token\r\n"),
		"keys/oversize":   bytes.Repeat([]byte{'a'}, 8193),
	})

	// A valid CLI module whose start section runs unreachable. Even instantiating
	// the guest (not just calling its exported entry point) would fail preflight.
	wasm := []byte{
		0, 'a', 's', 'm', 1, 0, 0, 0,
		1, 4, 1, 0x60, 0, 0, // Type: () -> ().
		3, 2, 1, 0, // Function: type 0.
		5, 3, 1, 0, 1, // Memory: one page.
		7, 19, 2, 6, 'm', 'e', 'm', 'o', 'r', 'y', 2, 0, 6, '_', 's', 't', 'a', 'r', 't', 0, 0,
		8, 1, 0, // Start: function 0.
		10, 5, 1, 3, 0, 0, 0x0b, // Body: no locals; unreachable; end.
	}
	manifestPath := filepath.Join(dir, "deployment.json")

	for _, tc := range []struct {
		name, want                                 string
		source                                     []byte
		artifactPath, digest, timeout              string
		grantRevision, grantDestination, grantFile string
		shadowedByWorkspace                        bool
	}{
		{name: "valid without guest instantiation"},
		{name: "invalid WASM with matching digest", source: []byte("not a WASM module"), want: "preflight-input"},
		{name: "invalid ABI with matching digest", source: bytes.Replace(wasm, []byte("memory"), []byte("memori"), 1), want: "preflight-input"},
		{name: "remote artifact", artifactPath: "https://catalog.test/artifact.wasm", want: "manifest-invalid"},
		{name: "artifact digest mismatch", digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", want: "preflight-input"},
		{name: "timeout over execution limit", timeout: "5m1s", want: "preflight-input"},
		{name: "grant for different capability revision", grantRevision: "other", want: "preflight-input"},
		{name: "cleartext non-loopback destination", grantDestination: "http://catalog.test/inventory", want: "preflight-input"},
		{name: "token path traverses parent", grantFile: "keys/../keys/automation", want: "manifest-invalid"},
		{name: "missing token", grantFile: "keys/nonexistent", want: "preflight-input"},
		{name: "token over broker bound", grantFile: "keys/oversize", want: "preflight-input"},
		{name: "Workspace target shadows runtime", shadowedByWorkspace: true, want: "manifest-invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := tc.source
			if source == nil {
				source = wasm
			}
			artifact := toolruntime.Artifact{
				Path: cmp.Or(tc.artifactPath, "wasm/catalog.wasm"), SHA256: cmp.Or(tc.digest, fmt.Sprintf("%x", sha256.Sum256(source))),
				Runtime: toolruntime.CLIRuntime, Handler: "_start", Credential: "catalog-read",
			}
			item := registeredRuntimeSettings{
				Namespace: "bookshop", CapabilityID: "catalog", CapabilityRevision: "v1", Artifact: artifact, Timeout: tc.timeout,
				Policy: approvedCommandPolicy{ID: "run-catalog", Revision: artifact.Revision(), Namespaces: []string{"bookshop"},
					InputSchema: json.RawMessage(`{"type":"object"}`), OutputSchema: json.RawMessage(`{"type":"object"}`)},
			}
			binding := toolruntime.Binding{Namespace: item.Namespace, CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision,
				CommandID: item.Policy.ID, CommandRevision: item.Policy.Revision}
			grant := toolruntime.Grant{
				Binding: binding, Subjects: []toolruntime.Subject{{User: "reader"}},
				Destination: cmp.Or(tc.grantDestination, "https://catalog.test/inventory"), TokenFile: cmp.Or(tc.grantFile, "keys/automation"),
			}
			grant.Binding.CapabilityRevision = cmp.Or(tc.grantRevision, binding.CapabilityRevision)
			gateway := map[string]any{
				"database":            map[string]string{"driver": "sqlite", "data_dir": "gateway-state"},
				"upstream_ca":         "trust/ca.pem",
				"registered_runtimes": []registeredRuntimeSettings{item},
				"runtime_credentials": map[string]toolruntime.Grant{item.Artifact.Credential: grant},
			}
			if tc.shadowedByWorkspace {
				binding.Namespace = "another-namespace"
				gateway["workspace_command_bindings"] = []toolruntime.Binding{binding}
			}
			gatewayJSON, err := json.Marshal(gateway)
			mustWork(t, err)
			manifest := fmt.Sprintf(`{"version":1,"roles":["access","gateway"],"listeners":{
				"grpc":"127.0.0.1:0","tls":{"cert":"access.pem","key_file":"access-key.pem"},
				"gateway":{"grpc":"127.0.0.1:0","tls":{"cert":"gateway.pem","key_file":"gateway-key.pem"}}},
				"access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"access-state"}},"gateway":%s}`, testAuthorityID, gatewayJSON)
			writeBootstrapFiles(t, dir, map[string][]byte{"deployment.json": []byte(manifest), "wasm/catalog.wasm": source})
			if got := CheckManifest(manifestPath); got != tc.want {
				t.Fatalf("check result = %q; want %q", got, tc.want)
			}
		})
	}
	for _, path := range []string{"gateway-state", "access-state"} {
		if _, err := os.Stat(filepath.Join(dir, path)); !os.IsNotExist(err) {
			t.Fatalf("preflight touched state: %v", err)
		}
	}
}
