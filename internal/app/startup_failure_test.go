package app

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
	"go.uber.org/fx"
)

func TestGraphFailureClosesAcquiredGatewayStore(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	actor := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"}}
	settings := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Gateway: &gatewaySettings{},
	}, []fixtureCredential{{Token: strings.Repeat("t", 32), Principal: actor}})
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

func TestLockedPostgresDatabaseFailsRoleStartupAndAllowsRetry(t *testing.T) {
	for _, tc := range []struct {
		role      Role
		lockSQL   string
		wantStage string
	}{
		{Gateway, `SELECT pg_advisory_xact_lock(1150154945, 1)`, "initialize gateway schema"},
		{Workspace, `SELECT name FROM workspace_provider WHERE slot = 1 FOR UPDATE`, "pin Workspace provider"},
	} {
		t.Run(string(tc.role), func(t *testing.T) {
			dsn := dbtest.DSN(t, "postgres")
			settings := startupAdmission(serviceSettings{})
			database := &databaseSettings{Driver: "postgres", DSN: dsn}
			if tc.role == Gateway {
				settings.Gateway = &gatewaySettings{Database: database}
			} else {
				settings.Workspace = &workspaceSettings{Database: database, Provider: "opensandbox", URL: "http://127.0.0.1:1", AllowLoopbackHTTP: true, DefaultImage: "template"}
				// Install the schema without pinning a provider, so the row lock
				// can block the pin rather than initial schema creation.
				store, err := workspacestorage.OpenServerStore(t.Context(), "postgres", dsn)
				mustWork(t, err)
				mustWork(t, store.Close())
			}
			db, err := serverdb.Open(t.Context(), "postgres", dsn)
			mustWork(t, err)
			t.Cleanup(func() { mustWork(t, db.Close()) })

			listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
			mustWork(t, err)
			cfg := Config{Role: tc.role, Listen: listener.Addr().String(), ConfigFile: writeTestSettings(t, settings)}
			mustWork(t, listener.Close())
			launch := func(extra ...fx.Option) error {
				configured, err := configuredOptions(cfg)
				mustWork(t, err)
				application := fx.New(configured, fx.NopLogger, fx.Options(extra...))
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				if err := application.Start(ctx); err != nil {
					return err
				}
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()
					mustWork(t, application.Stop(ctx))
				})
				return nil
			}

			// The independent lock outlives the startup deadline, but releases
			// automatically if a regression causes startup to wait indefinitely.
			guard, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			lock, err := db.BeginTx(guard, nil)
			mustWork(t, err)
			defer func() { _ = lock.Rollback() }()
			_, err = lock.ExecContext(guard, tc.lockSQL)
			mustWork(t, err)

			timeout := databaseStartupTimeout(500 * time.Millisecond)
			start := time.Now()
			err = launch(fx.Replace(timeout))
			if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), tc.wantStage) {
				t.Fatalf("locked startup: got %v, want deadline exceeded during %s", err, tc.wantStage)
			}
			if elapsed := time.Since(start); elapsed > 3*time.Second {
				t.Fatalf("locked startup took %v with a %v database deadline", elapsed, time.Duration(timeout))
			}
			listener, err = (&net.ListenConfig{}).Listen(t.Context(), "tcp", cfg.Listen)
			mustWork(t, err)
			mustWork(t, listener.Close())
			mustWork(t, lock.Rollback())

			mustWork(t, launch())
			if tc.role == Workspace {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
				defer cancel()
				var provider string
				mustWork(t, db.QueryRowContext(ctx, `SELECT name FROM workspace_provider WHERE slot = 1`).Scan(&provider))
				if provider != "opensandbox" {
					t.Fatalf("Workspace pinned provider %q after retry, want opensandbox", provider)
				}
			}
		})
	}
}

func TestInvalidWorkspacePolicyLeavesUnusedStoreAvailable(t *testing.T) {
	settings := startupAdmission(serviceSettings{
		DataDir:   t.TempDir(),
		Workspace: &workspaceSettings{Provider: "opensandbox", URL: "http://127.0.0.1:1", AllowLoopbackHTTP: true, DefaultImage: "template", DefaultTTL: "30s"},
	})
	err := startupConfigError(t, Workspace, settings)
	if !errors.Is(err, workspace.ErrInvalidArgument) {
		t.Fatalf("starting Workspace with a 30-second TTL: got %v, want invalid argument", err)
	}
	store, err := workspacestorage.OpenSQLite(t.Context(), settings.DatabasePath("workspace"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	mustWork(t, store.SetProvider(t.Context(), "cubesandbox"))
}

func TestRemovedWorkspaceProviderDoesNotFallBackToOpenSandbox(t *testing.T) {
	settings := startupAdmission(serviceSettings{
		DataDir:   t.TempDir(),
		Workspace: &workspaceSettings{Provider: "cubesandbox", URL: "http://127.0.0.1:1", DefaultImage: "template", DefaultTTL: "1m"},
	})
	err := startupConfigError(t, Workspace, settings)
	if !errors.Is(err, workspace.ErrInvalidArgument) || !strings.Contains(err.Error(), "unsupported workspace provider") {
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
			settings := startupAdmission(serviceSettings{
				DataDir:   t.TempDir(),
				Workspace: &workspaceSettings{URL: tc.url, AllowLoopbackHTTP: tc.allow, DefaultImage: "test:image"},
			})
			err := startupConfigError(t, Workspace, settings)
			if err == nil || !strings.Contains(err.Error(), "OpenSandbox requires HTTPS") {
				t.Fatalf("startup did not reject plaintext provider: %v", err)
			}
		})
	}
}

func startupAdmission(settings serviceSettings) serviceSettings {
	return fixtureAdmission(settings, []fixtureCredential{{Token: strings.Repeat("t", 32), Principal: identity.Actor{
		Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"},
	}}})
}

func startupConfigError(t *testing.T, role Role, settings serviceSettings) error {
	t.Helper()
	options, err := configuredOptions(Config{Role: role, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)})
	if err != nil {
		return err
	}
	return fx.New(options, fx.NopLogger).Err()
}
