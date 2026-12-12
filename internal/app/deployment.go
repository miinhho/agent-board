package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
)

var errBootstrapState = errors.New("SQLite state unavailable")
var errManifestRuntime = errors.New("invalid manifest registered runtime")
var errManifestCleanup = errors.New("manifest cleanup failed")

// CheckManifest verifies only the files selected by the manifest. It neither
// opens state nor activates any listener, provider, peer, or exporter.
func CheckManifest(path string, activate catalog.Activator) string {
	ready, err := manifest.Prepare(path)
	if err != nil {
		return manifest.FailureCategory(err)
	}
	ctx := context.Background()
	programs, err := compileRuntimePrograms(ctx, ready.Runtimes, activate)
	if err != nil {
		return manifest.FailureCategory(err)
	}
	return manifest.FailureCategory(programs.close(ctx))
}

// StartManifest opens only the services selected by the admitted manifest.
func StartManifest(ctx context.Context, path string, activate catalog.Activator) string {
	ready, err := manifest.Prepare(path)
	if err != nil {
		return manifest.FailureCategory(err)
	}
	err = serveManifest(ctx, ready, activate)
	if errors.Is(err, errManifestCleanup) {
		slog.Error("manifest cleanup failed")
	}
	switch {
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

func serveManifest(ctx context.Context, ready manifest.Ready, activate catalog.Activator, options ...fx.Option) (err error) {
	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	programs, err := compileRuntimePrograms(openCtx, ready.Runtimes, activate)
	if err != nil {
		return errors.Join(errManifestRuntime, err)
	}
	var directories, resources buildResources
	defer func() { err = joinManifestCleanup(err, directories.close()) }()
	sockets := manifestSocketPlan(ready)
	defer sockets.close()
	defer func() { err = joinManifestCleanup(err, resources.close()) }()
	if len(programs) != 0 {
		resources.own(func() error { return programs.close(context.Background()) })
	}
	if err := sockets.reserve(openCtx); err != nil {
		return err
	}

	exclusiveDispatch := false
	for _, role := range ready.Roles {
		path := ready.Databases[role].SQLite
		if path == "" {
			continue
		}
		namespace, err := sqlitestate.Hold(path)
		if err != nil {
			return errors.Join(errBootstrapState, err)
		}
		directories.own(namespace.Close)
		if role == Execution {
			exclusiveDispatch = true
		}
	}

	servers := manifestServers{sockets: &sockets, failures: make(chan error, 1)}
	graph := assembly{
		plan: ready.Deployment, managed: &ready.ManagedServices, sockets: &sockets, open: openCtx,
		programs: programs, exclusiveDispatch: exclusiveDispatch,
	}
	application := fx.New(graph.installedOptions(ready.Telemetry, &resources, &servers), fx.Options(options...))
	if err := application.Err(); err != nil {
		return err
	}
	if err := openCtx.Err(); err != nil {
		return err
	}

	// Join serving and workers before closing their dependencies even if
	// startup stopped partway through.
	defer func() { err = joinManifestCleanup(err, servers.drain()) }()
	if err := servers.start(openCtx); err != nil {
		return err
	}
	if err := openCtx.Err(); err != nil {
		return err
	}
	cancel()
	select {
	case <-ctx.Done():
		return nil
	case err := <-servers.failures:
		return err
	}
}

func joinManifestCleanup(err, cleanup error) error {
	if cleanup == nil {
		return err
	}
	return errors.Join(err, errManifestCleanup, cleanup)
}
