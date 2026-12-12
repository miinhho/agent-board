package integration

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
)

func TestManifestCheckPreservesCaseSensitiveGatewayKeys(t *testing.T) {
	path := configtest.WriteGatewayRuntimeManifest(t, configtest.GatewayRuntimeOptions{})
	dir := filepath.Dir(path)
	ca, signer := configtest.BootstrapTestCertificate(t, 21, nil, nil, 0)
	web, key := configtest.BootstrapTestCertificate(t, 22, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	configtest.WriteBootstrapFiles(t, dir, map[string][]byte{
		"web.pem": []byte(configtest.BootstrapTestCertificatePEM(web, ca)), "web-key.pem": configtest.BootstrapTestKey(t, key),
	})
	raw, err := os.ReadFile(path)
	mustWork(t, err)
	var doc, gatewayJSON, listeners map[string]json.RawMessage
	mustWork(t, json.Unmarshal(raw, &doc))
	mustWork(t, json.Unmarshal(doc["gateway"], &gatewayJSON))
	mustWork(t, json.Unmarshal(doc["listeners"], &listeners))
	write := func(t *testing.T, address string) {
		t.Helper()
		gatewayJSON["http"] = json.RawMessage(fmt.Sprintf(`{"grpc":%q,"tls":{"cert":"web.pem","key_file":"web-key.pem"}}`, address))
		doc["gateway"], err = json.Marshal(gatewayJSON)
		mustWork(t, err)
		doc["listeners"], err = json.Marshal(listeners)
		mustWork(t, err)
		data, err := json.Marshal(doc)
		mustWork(t, err)
		mustWork(t, os.WriteFile(path, data, 0o600))
	}
	routes := map[string]mcphttp.Route{
		"/Tools": {Namespace: "bookshop", VirtualServerID: "upper"},
		"/tools": {Namespace: "bookshop", VirtualServerID: "lower"},
	}
	gatewayJSON["mcp_paths"], err = json.Marshal(routes)
	mustWork(t, err)
	var runtimes []config.RegisteredRuntimeSettings
	mustWork(t, json.Unmarshal(gatewayJSON["registered_runtimes"], &runtimes))
	schema := json.RawMessage(`{"type":"object","properties":{"id":{"type":"integer"},"ID":{"type":"string"}},"required":["id","ID"],"additionalProperties":false}`)
	runtimes[0].Policy.InputSchema, runtimes[0].Policy.OutputSchema = schema, schema
	gatewayJSON["registered_runtimes"], err = json.Marshal(runtimes)
	mustWork(t, err)
	listeners["gateway"] = json.RawMessage(`{"grpc":"127.0.0.1:43001","tls":{"cert":"gateway.pem","key_file":"gateway-key.pem"}}`)
	write(t, "127.0.0.1:0")
	if got := app.CheckManifest(path, toolruntime.Activate); got != "" {
		t.Fatalf("case-sensitive keys rejected: %s", got)
	}
	ready, err := manifest.Prepare(path)
	mustWork(t, err)
	for path, want := range routes {
		if got := ready.GatewayRoutes.MCP[path]; got != want {
			t.Fatalf("MCP path %q resolved to %+v, want %+v", path, got, want)
		}
	}
	policy := ready.Runtimes[0].RegisteredRoute.Policy
	valid, swapped := []byte(`{"id":1,"ID":"one"}`), []byte(`{"id":"one","ID":1}`)
	if !policy.InputAllowed(valid) || !policy.OutputAllowed(valid) || policy.InputAllowed(swapped) || policy.OutputAllowed(swapped) {
		t.Fatal("prepared runtime schemas did not preserve the distinct id and ID contracts")
	}
	configtest.AssertGatewayRuntimeStateUntouched(t, path)
	for _, address := range []string{"127.0.0.1:43001", "localhost:43001"} {
		t.Run(address, func(t *testing.T) {
			write(t, address)
			if got := app.CheckManifest(path, nil); got != "manifest-invalid" {
				t.Fatalf("conflicting HTTP and gRPC addresses: got %q, want manifest-invalid", got)
			}
			configtest.AssertGatewayRuntimeStateUntouched(t, path)
		})
	}
}

func TestManifestRejectsUnavailableRuntimeArtifact(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options configtest.GatewayRuntimeOptions
		want    string
	}{
		{name: "empty path", want: "manifest-invalid"},
		{name: "invalid digest", options: configtest.GatewayRuntimeOptions{Digest: strings.Repeat("z", 64)}, want: "preflight-input"},
		{name: "missing file", options: configtest.GatewayRuntimeOptions{ArtifactPath: "missing.wasm"}, want: "preflight-input"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := configtest.WriteGatewayRuntimeManifest(t, tc.options)
			if tc.name == "empty path" {
				editManifestRuntimeArtifact(t, path, func(artifact *catalog.Artifact) { artifact.Path = "" })
			}
			if got := app.CheckManifest(path, toolruntime.Activate); got != tc.want {
				t.Fatalf("check result = %q; want %q", got, tc.want)
			}
			configtest.AssertGatewayRuntimeStateUntouched(t, path)
		})
	}
	t.Run("missing guest handler with matching digest", func(t *testing.T) {
		source, err := os.ReadFile(filepath.Join("..", "..", "toolruntime", "testdata", "inspection-r1.wasm"))
		mustWork(t, err)
		path := configtest.WriteGatewayRuntimeManifest(t, configtest.GatewayRuntimeOptions{Source: source})
		editManifestRuntimeArtifact(t, path, func(artifact *catalog.Artifact) {
			artifact.Runtime, artifact.Handler = catalog.HandlerRuntime, "absent"
		})
		_, err = manifest.Prepare(path)
		mustWork(t, err)
		if got := app.CheckManifest(path, toolruntime.Activate); got != "preflight-input" {
			t.Fatalf("offline check accepted missing guest handler: %q", got)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if got := app.StartManifest(ctx, path, toolruntime.Activate); got != "preflight-input" {
			t.Fatalf("startup accepted missing guest handler: %q", got)
		}
		configtest.AssertGatewayRuntimeStateUntouched(t, path)
	})
}

func editManifestRuntimeArtifact(t *testing.T, path string, edit func(*catalog.Artifact)) {
	t.Helper()
	raw, err := os.ReadFile(path)
	mustWork(t, err)
	var doc map[string]json.RawMessage
	mustWork(t, json.Unmarshal(raw, &doc))
	var gatewayJSON map[string]json.RawMessage
	mustWork(t, json.Unmarshal(doc["gateway"], &gatewayJSON))
	var runtimes []config.RegisteredRuntimeSettings
	mustWork(t, json.Unmarshal(gatewayJSON["registered_runtimes"], &runtimes))
	var grants map[string]catalog.Grant
	mustWork(t, json.Unmarshal(gatewayJSON["runtime_credentials"], &grants))
	item := &runtimes[0]
	edit(&item.Artifact)
	item.Policy.Revision = item.Artifact.Revision()
	grant := grants[item.Artifact.Credential]
	grant.Binding.CommandRevision = item.Policy.Revision
	grants[item.Artifact.Credential] = grant
	gatewayJSON["registered_runtimes"], err = json.Marshal(runtimes)
	mustWork(t, err)
	gatewayJSON["runtime_credentials"], err = json.Marshal(grants)
	mustWork(t, err)
	doc["gateway"], err = json.Marshal(gatewayJSON)
	mustWork(t, err)
	data, err := json.Marshal(doc)
	mustWork(t, err)
	mustWork(t, os.WriteFile(path, data, 0o600))
}

func TestWorkspaceCommandPolicySchemaReferences(t *testing.T) {
	file := filepath.Join(t.TempDir(), "value.json")
	mustWork(t, os.WriteFile(file, []byte(`{"type":"integer"}`), 0o600))
	fileURL := (&url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(file), "/")}).String()
	schema := func(ref string) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"type":"object","$defs":{"value":{"type":"integer"}},"properties":{"n":{"$ref":%q}},"required":["n"]}`, ref))
	}
	for _, external := range []string{"none", "input", "output"} {
		t.Run(external, func(t *testing.T) {
			item := config.WorkspaceCommandSettings{
				Policy: config.ApprovedCommandPolicy{
					ID: "increment", Revision: "v1", Namespaces: []string{"tenant"},
					InputSchema: schema("#/$defs/value"), OutputSchema: schema("#/$defs/value"),
				},
				Image: "image@sha256:" + strings.Repeat("a", 64), Argv: []string{"program"},
			}
			switch external {
			case "input":
				item.Policy.InputSchema = schema(fileURL)
			case "output":
				item.Policy.OutputSchema = schema(fileURL)
			}
			commands, err := config.CompileWorkspaceCommands([]config.WorkspaceCommandSettings{item})
			if external != "none" {
				if err == nil || !strings.Contains(err.Error(), external+" schema") {
					t.Fatalf("external %s reference: %v", external, err)
				}
				return
			}
			mustWork(t, err)
			policy := commands[gateway.CommandTarget{ID: item.Policy.ID, Revision: item.Policy.Revision}].CommandPolicy
			valid, invalid := []byte(`{"n":40}`), []byte(`{"n":"forty"}`)
			if !policy.InputAllowed(valid) || !policy.OutputAllowed(valid) || policy.InputAllowed(invalid) || policy.OutputAllowed(invalid) {
				t.Fatal("local definition was not applied to both schemas")
			}
		})
	}
}
