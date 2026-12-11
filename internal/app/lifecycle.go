package app

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"go.uber.org/fx"
)

// Fx skips lifecycle hooks when graph construction fails. Until startup,
// those same cleanup functions are also owned by the graph error hook.
type buildResources struct {
	pending []func(context.Context) error
}

func (r *buildResources) own(lc fx.Lifecycle, closeResource func(context.Context) error) {
	r.pending = append(r.pending, closeResource)
	lc.Append(fx.Hook{OnStop: closeResource})
}

func (r *buildResources) useLifecycle(lc fx.Lifecycle) {
	lc.Append(fx.Hook{OnStart: func(context.Context) error {
		r.pending = nil
		return nil
	}})
}

func (r *buildResources) HandleError(buildErr error) {
	var cleanupErr error
	for i := len(r.pending) - 1; i >= 0; i-- {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		cleanupErr = errors.Join(cleanupErr, r.pending[i](ctx))
		cancel()
	}
	r.pending = nil
	if cleanupErr != nil {
		slog.Error("close resources after graph failure", "build_error", buildErr, "cleanup_error", cleanupErr)
	}
}

type componentStarts struct {
	fx.In
	Lifecycle fx.Lifecycle
	Gateway   *gatewayHTTP      `optional:"true"`
	Execution *executionProcess `optional:"true"`
}

func startComponents(components componentStarts) {
	if components.Gateway != nil {
		components.Lifecycle.Append(components.Gateway.Hook)
	}
	if components.Execution != nil {
		components.Lifecycle.Append(components.Execution.workers)
	}
}
