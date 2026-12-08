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
)

type transport struct {
	server        *grpc.Server
	health        *health.Server
	listener      net.Listener
	cancelWatches context.CancelFunc
}

func newTransport(server *grpc.Server) *transport {
	status := health.NewServer()
	status.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	watches, cancel := context.WithCancel(context.Background())
	healthpb.RegisterHealthServer(server, healthService{Server: status, watches: watches})
	return &transport{server: server, health: status, cancelWatches: cancel}
}

// An open health watch would otherwise keep GracefulStop waiting indefinitely.
type healthService struct {
	*health.Server
	watches context.Context
}

func (s healthService) Watch(request *healthpb.HealthCheckRequest, stream healthpb.Health_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	stop := context.AfterFunc(s.watches, cancel)
	defer stop()
	defer cancel()
	return s.Server.Watch(request, healthWatch{Health_WatchServer: stream, ctx: ctx})
}

type healthWatch struct {
	healthpb.Health_WatchServer
	ctx context.Context
}

func (w healthWatch) Context() context.Context { return w.ctx }

func reserveTransport(lc fx.Lifecycle, cfg Config, t *transport) {
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			var listen net.ListenConfig
			listener, err := listen.Listen(ctx, "tcp", cfg.Listen)
			if err != nil {
				return err
			}
			t.listener = listener
			return nil
		},
		OnStop: func(context.Context) error {
			err := t.listener.Close()
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		},
	})
}

func registerTransport(lc fx.Lifecycle, shutdown fx.Shutdowner, cfg Config, t *transport) {
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			t.health.SetServingStatus(bootstrapService, healthpb.HealthCheckResponse_SERVING)
			go func() {
				if err := t.server.Serve(t.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
					slog.Error("gRPC service stopped", "error", err)
					if err := shutdown.Shutdown(fx.ExitCode(1)); err != nil {
						slog.Error("requesting shutdown", "error", err)
					}
				}
			}()
			slog.Info("gRPC listening", "address", t.listener.Addr().String(), "role", cfg.Role)
			return nil
		},
		OnStop: func(ctx context.Context) error {
			t.health.Shutdown()
			t.cancelWatches()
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
