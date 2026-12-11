package app

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app/config/manifest"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

func writeTestSettings(t *testing.T, settings serviceSettings) string {
	t.Helper()
	data, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "service.json")
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func startRole(t *testing.T, role Role, settings serviceSettings, extra ...fx.Option) *transport {
	t.Helper()
	file := writeTestSettings(t, settings)
	config := Config{Role: role, Listen: "127.0.0.1:0", ConfigFile: file}
	options, err := configuredOptions(config)
	if err != nil {
		t.Fatal(err)
	}
	var transport *transport
	application := fx.New(options, fx.Populate(&transport), fx.NopLogger, fx.Options(extra...))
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
	return transport
}

func testConnection(t *testing.T, server *transport) *grpc.ClientConn {
	t.Helper()
	conn, err := dialService(server.listener.Addr().String())
	mustWork(t, err)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return conn
}

func startInstalledManifest(t *testing.T, ctx context.Context, ready manifest.Ready) func() {
	t.Helper()
	life, end := context.WithCancel(ctx)
	result := make(chan error, 1)
	go func() { result <- serveManifest(life, ready) }()
	stop := sync.OnceFunc(func() { end(); mustWork(t, <-result) })
	t.Cleanup(stop)
	return stop
}

func mustWork(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
