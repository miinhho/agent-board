package app

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

var errBootstrapState = errors.New("SQLite state unavailable")
var errManifestRuntime = errors.New("invalid manifest registered runtime")

// StartManifest opens only the services selected by the admitted manifest.
func StartManifest(ctx context.Context, path string) string {
	ready, err := prepareDeployment(path)
	if err != nil {
		return bootstrapFailureCategory(err)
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
	default:
		return "startup-resource"
	}
}

func serveManifest(ctx context.Context, ready bootstrapReady) error {
	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	programs, err := ready.compilePrograms(openCtx)
	if err != nil {
		return errors.Join(errManifestRuntime, err)
	}
	defer func() { _ = programs.close(context.Background()) }()
	exports, err := newBootstrapOTLPExporters(openCtx, ready.telemetry)
	if err != nil {
		return err
	}
	var tel *telemetry
	if exports != nil {
		defer func() {
			join := context.Background()
			if tel == nil {
				_ = exports.shutdown(join)
			} else {
				_ = tel.stop(join)
				exports.transport.CloseIdleConnections()
			}
		}()
	}
	sockets := ready.sockets()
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
	tel = startInstalledTelemetry(exports)

	var components installedComponents
	defer components.close()
	if err := components.mount(openCtx, ready, &sockets, programs, tel); err != nil {
		return err
	}
	return sockets.serve(ctx, openCtx, cancel, components.workers, components.stopObservers)
}
