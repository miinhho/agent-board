package app

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
)

func TestConfigCheckPreservesCaseSensitiveKeysAndValidatesArtifact(t *testing.T) {
	root := t.TempDir()
	actor := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	wasm, err := os.ReadFile(filepath.Join("..", "toolruntime", "testdata", "handler.wasm"))
	mustWork(t, err)
	artifact := toolruntime.Artifact{Path: "artifact.wasm", SHA256: fmt.Sprintf("%x", sha256.Sum256(wasm)), Runtime: toolruntime.HandlerRuntime, Handler: "echo"}
	mustWork(t, os.WriteFile(filepath.Join(root, artifact.Path), wasm, 0o600))
	schema := json.RawMessage(`{"type":"object","properties":{"id":{"type":"integer"},"ID":{"type":"string"}}}`)
	config := fixtureAdmission(serviceSettings{DataDir: "unopened", Gateway: &gatewaySettings{
		HTTPListen: "127.0.0.1:0",
		MCP: map[string]mcpRoute{
			"/Tools": {Namespace: actor.Namespace, VirtualServerID: "upper"},
			"/tools": {Namespace: actor.Namespace, VirtualServerID: "lower"},
		},
	}}, []fixtureCredential{{Token: strings.Repeat("p", 32), Principal: actor}}, actor)
	path := filepath.Join(root, "services.json")
	check := Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: path, Check: true}
	write := func(t *testing.T, a toolruntime.Artifact) {
		t.Helper()
		config.Gateway.RegisteredRuntimes = []registeredRuntimeSettings{{
			Namespace: actor.Namespace, CapabilityID: "echo", CapabilityRevision: "v1", Artifact: a,
			Policy: approvedCommandPolicy{ID: "echo", Revision: a.Revision(), Namespaces: []string{actor.Namespace}, InputSchema: schema, OutputSchema: schema},
		}}
		data, err := json.Marshal(config)
		mustWork(t, err)
		mustWork(t, os.WriteFile(path, data, 0o600))
	}
	write(t, artifact)
	mustWork(t, Run(check))
	for _, tc := range []struct {
		name, path, digest, diagnostic string
	}{
		{"empty_path", "", artifact.SHA256, "requires a path"},
		{"invalid_digest", artifact.Path, strings.Repeat("z", 64), "valid SHA-256"},
		{"missing_file", "missing.wasm", artifact.SHA256, "regular artifact file"},
		{"replaced_artifact", artifact.Path, strings.Repeat("a", 64), "artifact digest mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := artifact
			bad.Path, bad.SHA256 = tc.path, tc.digest
			write(t, bad)
			if err := Run(check); err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("invalid artifact passed validation: %v", err)
			}
		})
	}
	unknownHandler := artifact
	unknownHandler.Handler = "absent"
	write(t, unknownHandler)
	if err := Run(check); err == nil || !strings.Contains(err.Error(), "registered handler") {
		t.Fatalf("missing guest handler passed validation: %v", err)
	}
	if _, err := configuredOptions(check); err == nil || !strings.Contains(err.Error(), "registered handler") {
		t.Fatalf("startup options accepted an unavailable guest handler: %v", err)
	}
	config.Gateway.HTTPListen, check.Listen = "127.0.0.1:43001", "127.0.0.1:43001"
	write(t, artifact)
	if err := Run(check); err == nil || !strings.Contains(err.Error(), "conflicts with the gRPC listener") {
		t.Fatalf("conflicting listeners passed validation: %v", err)
	}
	writeSplitTLSChain(t, root, "local")
	config.TLS = tlsFiles{Cert: "local-leaf.pem", Key: "local-key.pem"}
	config.Gateway.HTTPListen = "localhost:43001"
	write(t, artifact)
	if err := Run(check); err == nil || !strings.Contains(err.Error(), "conflicts with the gRPC listener") {
		t.Fatalf("ambiguous hostname on a shared port passed validation: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, config.DataDir)); !os.IsNotExist(err) {
		t.Fatalf("config validation opened storage: %v", err)
	}
}
