package app

import (
	"context"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

func TestManifestShutdownKeepsDependenciesAliveUntilWorkersStop(t *testing.T) {
	var mu sync.Mutex
	var stopped []Role
	record := func(role Role) {
		mu.Lock()
		stopped = append(stopped, role)
		mu.Unlock()
	}
	var sockets manifestSockets
	for index, role := range map[int]Role{
		manifestGatewayPublic: Gateway, manifestExecutionPublic: Execution,
		manifestWorkspacePublic: Workspace, manifestInboxPublic: Inbox, manifestAccessPublic: config.Access,
	} {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		mustWork(t, err)
		t.Cleanup(func() { _ = listener.Close() })
		sockets[index] = manifestSocket{role: role, listener: listener, receiver: shutdownWitness{stop: func() {
			record(role)
			_ = listener.Close()
		}}}
	}
	workers := &executionProcess{workers: fx.Hook{OnStop: func(context.Context) error {
		record("workers")
		return nil
	}}}
	failures := make(chan error, len(sockets))
	app := fx.New(fx.NopLogger, fx.Invoke(func(lc fx.Lifecycle) {
		sockets.register(lc, workers, func() { record("observers") }, failures)
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	mustWork(t, app.Start(ctx))
	mustWork(t, app.Stop(ctx))
	if want := []Role{Gateway, Execution, "workers", Workspace, "observers", Inbox, config.Access}; !slices.Equal(stopped, want) {
		t.Fatalf("shutdown order = %v, want %v", stopped, want)
	}
	select {
	case err := <-failures:
		t.Fatalf("shutdown reported a listener failure: %v", err)
	default:
	}
}

type shutdownWitness struct{ stop func() }

func (w shutdownWitness) Serve(listener net.Listener) error {
	conn, err := listener.Accept()
	if err != nil {
		return grpc.ErrServerStopped
	}
	return conn.Close()
}

func (w shutdownWitness) Stop() { w.stop() }
