package app

import (
	"context"
	"net"
	"testing"
	"time"

	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestBootstrapHealthAndShutdown(t *testing.T) {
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
