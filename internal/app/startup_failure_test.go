package app

import (
	"errors"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
)

func TestGraphFailureClosesAcquiredGatewayStore(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	actor := identity.Principal{Kind: identity.User, TenantID: "tenant", SubjectID: "user"}
	settings := serviceSettings{
		DataDir: t.TempDir(), Gateway: &gatewaySettings{},
		Credentials: []auth.Credential{{Token: strings.Repeat("t", 32), Principal: actor}},
	}
	configured, err := configuredOptions(Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)})
	mustWork(t, err)
	var acquired *gateway.Service
	failure := errors.New("later graph initialization failed")
	application := fx.New(configured, fx.Invoke(func(svc *gateway.Service) error {
		if _, err := svc.ListCapabilities(t.Context(), actor); err != nil {
			return err
		}
		acquired = svc
		return failure
	}), fx.NopLogger)
	if err := application.Start(t.Context()); !errors.Is(err, failure) || acquired == nil {
		t.Fatalf("expected graph failure after opening Gateway store, got %v", err)
	}
	if _, err := acquired.ListCapabilities(t.Context(), actor); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Fatalf("Gateway store remained usable after graph failure: %v", err)
	}
}

func TestInvalidWorkspacePolicyLeavesUnusedStoreAvailable(t *testing.T) {
	settings := serviceSettings{
		DataDir:     t.TempDir(),
		Workspace:   &workspaceSettings{Provider: "opensandbox", URL: "http://127.0.0.1:1", AllowLoopbackHTTP: true, DefaultImage: "template", DefaultTTL: "30s"},
		Credentials: []auth.Credential{{Token: strings.Repeat("t", 32), Principal: identity.Principal{Kind: identity.User, TenantID: "tenant", SubjectID: "user"}}},
	}
	configured, err := configuredOptions(Config{Role: Workspace, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)})
	mustWork(t, err)
	if err := fx.New(configured, fx.NopLogger).Err(); !errors.Is(err, workspace.ErrInvalidArgument) {
		t.Fatalf("starting Workspace with a 30-second TTL: got %v, want invalid argument", err)
	}
	store, err := settings.openWorkspaceStore(t.Context())
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	mustWork(t, store.SetProvider(t.Context(), "cubesandbox"))
}

func TestRemovedWorkspaceProviderDoesNotFallBackToOpenSandbox(t *testing.T) {
	settings := serviceSettings{
		DataDir:     t.TempDir(),
		Workspace:   &workspaceSettings{Provider: "cubesandbox", URL: "http://127.0.0.1:1", DefaultImage: "template", DefaultTTL: "1m"},
		Credentials: []auth.Credential{{Token: strings.Repeat("t", 32), Principal: identity.Principal{Kind: identity.User, TenantID: "tenant", SubjectID: "user"}}},
	}
	configured, err := configuredOptions(Config{Role: Workspace, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)})
	mustWork(t, err)
	if err := fx.New(configured, fx.NopLogger).Err(); !errors.Is(err, workspace.ErrInvalidArgument) || !strings.Contains(err.Error(), "unsupported workspace provider") {
		t.Fatalf("removed workspace provider was not rejected: %v", err)
	}
}

func TestWorkspaceRejectsPlaintextAtStartup(t *testing.T) {
	for _, tc := range []struct {
		name, url string
		allow     bool
	}{
		{name: "loopback without opt-in", url: "http://127.0.0.1:1"},
		{name: "private IP with opt-in", url: "http://10.0.0.2:1", allow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := serviceSettings{
				DataDir:     t.TempDir(),
				Workspace:   &workspaceSettings{URL: tc.url, AllowLoopbackHTTP: tc.allow, DefaultImage: "test:image"},
				Credentials: []auth.Credential{{Token: strings.Repeat("t", 32), Principal: identity.Principal{Kind: identity.User, TenantID: "tenant", SubjectID: "user"}}},
			}
			configured, err := configuredOptions(Config{Role: Workspace, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)})
			mustWork(t, err)
			if err := fx.New(configured, fx.NopLogger).Err(); err == nil || !strings.Contains(err.Error(), "OpenSandbox requires HTTPS") {
				t.Fatalf("startup did not reject plaintext provider: %v", err)
			}
		})
	}
}
