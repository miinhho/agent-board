package app

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
)

var errBootstrapState = errors.New("SQLite state unavailable")
var errManifestRuntime = errors.New("invalid manifest registered runtime")

// CheckManifest verifies only the files selected by the manifest. It neither
// opens state nor activates any listener, provider, peer, or exporter.
func CheckManifest(path string) string {
	ready, err := manifest.Prepare(path)
	if err != nil {
		return manifest.FailureCategory(err)
	}
	ctx := context.Background()
	programs, err := compileRuntimePrograms(ctx, ready.Runtimes)
	if err != nil {
		return manifest.FailureCategory(err)
	}
	return manifest.FailureCategory(programs.close(ctx))
}

// StartManifest opens only the services selected by the admitted manifest.
func StartManifest(ctx context.Context, path string) string {
	ready, err := manifest.Prepare(path)
	if err != nil {
		return manifest.FailureCategory(err)
	}
	switch err := serveManifest(ctx, ready); {
	case err == nil:
		return ""
	case errors.Is(err, access.ErrAuthorityMismatch):
		return "authority-mismatch"
	case errors.Is(err, errManifestRuntime):
		return "preflight-input"
	case errors.Is(err, access.ErrBootstrapHistory), errors.Is(err, access.ErrBootstrapRequired):
		return "enrollment-required"
	case errors.Is(err, errBootstrapState):
		return "state-unavailable"
	case errors.Is(err, workspace.ErrProviderMismatch):
		return "workspace-provider-mismatch"
	case errors.Is(err, workspace.ErrProviderUnpinned):
		return "workspace-provider-unpinned"
	default:
		return "startup-resource"
	}
}

func serveManifest(ctx context.Context, ready manifest.Ready) error {
	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	programs, err := compileRuntimePrograms(openCtx, ready.Runtimes)
	if err != nil {
		return errors.Join(errManifestRuntime, err)
	}
	transferred := false
	defer func() {
		if !transferred {
			_ = programs.close(context.Background())
		}
	}()
	sockets := manifestSocketPlan(ready)
	defer sockets.close()
	if err := sockets.reserve(openCtx); err != nil {
		return err
	}

	for _, role := range ready.Roles {
		path := ready.Databases[role].SQLite
		if path == "" {
			continue
		}
		namespace, err := sqlitestate.Hold(path)
		if err != nil {
			return errors.Join(errBootstrapState, err)
		}
		defer func() { _ = namespace.Close() }()
	}

	failures := make(chan error, 1)
	graph := assembly{plan: ready.Deployment, managed: &ready.ManagedServices, sockets: &sockets, open: openCtx, programs: programs}
	transferred = true
	application := fx.New(graph.installedOptions(ready.Telemetry, failures))
	if err := application.Start(openCtx); err != nil {
		return err
	}
	cancel()
	select {
	case <-ctx.Done():
	case err = <-failures:
	}
	return errors.Join(err, application.Stop(context.Background()))
}
