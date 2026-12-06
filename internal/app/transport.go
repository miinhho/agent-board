package app

import (
	"context"
	"errors"
	"log/slog"
	"net"

	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const bootstrapService = "agent-board.bootstrap"

var transportModule = fx.Module("transport",
	fx.Provide(grpc.NewServer, newTransport),
	fx.Invoke(registerTransport),
)

type transport struct {
	server   *grpc.Server
	health   *health.Server
	listener net.Listener
}

func newTransport(server *grpc.Server) *transport {
	status := health.NewServer()
	// Only the named bootstrap health check is available. It is not a
	// readiness assertion for any domain service.
	status.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	healthpb.RegisterHealthServer(server, status)
	return &transport{server: server, health: status}
}

func registerTransport(lc fx.Lifecycle, shutdown fx.Shutdowner, cfg Config, t *transport) {
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			var listen net.ListenConfig
			listener, err := listen.Listen(ctx, "tcp", cfg.Listen)
			if err != nil {
				return err
			}
			t.listener = listener
			t.health.SetServingStatus(bootstrapService, healthpb.HealthCheckResponse_SERVING)
			go func() {
				if err := t.server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
					slog.Error("gRPC service stopped", "error", err)
					if err := shutdown.Shutdown(fx.ExitCode(1)); err != nil {
						slog.Error("requesting shutdown", "error", err)
					}
				}
			}()
			slog.Info("gRPC listening", "address", listener.Addr().String(), "role", cfg.Role)
			return nil
		},
		OnStop: func(ctx context.Context) error {
			t.health.Shutdown()
			done := make(chan struct{})
			go func() {
				t.server.GracefulStop()
				close(done)
			}()
			select {
			case <-done:
				return nil
			case <-ctx.Done():
				t.server.Stop()
				return ctx.Err()
			}
		},
	})
}
