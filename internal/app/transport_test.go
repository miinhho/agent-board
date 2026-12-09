package app

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"go.uber.org/fx"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestBootstrapHealthAndShutdown(t *testing.T) {
	// Register first so the application and client cleanups run before the leak check.
	t.Cleanup(func() { goleak.VerifyNone(t) })
	configured, err := options(Config{Role: All, Listen: "127.0.0.1:0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := fx.ValidateApp(configured); err != nil {
		t.Fatal(err)
	}
	var transport *transport
	application := fx.New(configured, fx.Populate(&transport), fx.NopLogger)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := application.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := application.Stop(ctx); err != nil {
			t.Error(err)
		}
	})

	address := transport.listener.Addr().String()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	client := healthpb.NewHealthClient(conn)
	response, err := client.Check(ctx, &healthpb.HealthCheckRequest{Service: bootstrapService}, grpc.WaitForReady(true))
	if err != nil || response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("bootstrap health = %v, %v", response, err)
	}
	response, err = client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || response.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("whole application health = %v, %v", response, err)
	}
	_, err = client.Check(ctx, &healthpb.HealthCheckRequest{Service: "execution"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unregistered service health error = %v; want NotFound", err)
	}

	// The watch must outlive the stop deadline, or the client could mask a
	// server that waits for the watch to close instead of cancelling it.
	watchCtx, cancelWatch := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancelWatch()
	watch, err := client.Watch(watchCtx, &healthpb.HealthCheckRequest{Service: bootstrapService})
	if err != nil {
		t.Fatal(err)
	}
	response, err = watch.Recv()
	if err != nil || response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("initial watch health = %v, %v", response, err)
	}

	if err := application.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	connection, err := net.DialTimeout("tcp", address, time.Second)
	if err == nil {
		t.Fatalf("listener still accepts connections after shutdown (connection close: %v)", connection.Close())
	}
	if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
		t.Fatalf("probe timed out rather than observing a closed listener: %v", err)
	}
}

func TestUnavailableListenerClosesResourcesWithoutStartingWork(t *testing.T) {
	var listen net.ListenConfig
	listener, err := listen.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	started, closed := false, false
	component := fx.Module("gateway",
		fx.Invoke(func(lc fx.Lifecycle) {
			lc.Append(fx.Hook{OnStop: func(context.Context) error {
				closed = true
				return nil
			}})
		}),
		fx.Provide(func() *gatewayHTTP {
			return &gatewayHTTP{Hook: fx.Hook{OnStart: func(context.Context) error {
				started = true
				return nil
			}}}
		}),
	)
	configured, err := options(Config{Role: Gateway, Listen: listener.Addr().String()}, map[Role]fx.Option{Gateway: component})
	if err != nil {
		t.Fatal(err)
	}
	application := fx.New(configured, fx.NopLogger)
	if err := application.Start(t.Context()); err == nil || started || !closed {
		t.Fatalf("occupied listener: start error=%v, work started=%v, resources closed=%v", err, started, closed)
	}
}

func TestShutdownStopsWorkersBeforeDrainingGateway(t *testing.T) {
	stopped := make(chan struct{})
	drained := make(chan struct{})
	gateway := fx.Module("gateway", fx.Provide(func() *gatewayHTTP {
		return &gatewayHTTP{Hook: fx.Hook{OnStop: func(ctx context.Context) error {
			select {
			case <-stopped:
				close(drained)
				return nil
			default:
				return errors.New("Gateway drain began before Execution stopped")
			}
		}}}
	}))
	execution := fx.Module("execution", fx.Provide(func() *executionProcess {
		return &executionProcess{workers: fx.Hook{OnStop: func(context.Context) error {
			close(stopped)
			return nil
		}}}
	}))
	configured, err := options(Config{Role: All, Listen: "127.0.0.1:0"}, map[Role]fx.Option{Gateway: gateway, Execution: execution})
	if err != nil {
		t.Fatal(err)
	}
	application := fx.New(configured, fx.NopLogger)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := application.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := application.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-drained:
	default:
		t.Fatal("shutdown did not drain the gateway")
	}
}
