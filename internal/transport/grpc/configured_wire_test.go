package grpctransport_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/test/bufconn"
)

func configuredWireServer(t *testing.T, callers []auth.Credential, memberships map[string]identity.Membership, opts ...grpc.ServerOption) (*grpc.Server, identity.Namespaces) {
	t.Helper()
	creds, err := auth.NewCredentials(callers)
	check(t, err)
	policy, err := identity.NewNamespaces(memberships)
	check(t, err)
	unary, stream := grpctransport.ConfiguredNamespace(policy)
	return grpc.NewServer(append(opts,
		grpc.ChainUnaryInterceptor(creds.Unary(), unary),
		grpc.ChainStreamInterceptor(creds.Stream(), stream),
		grpc.WaitForHandlers(true),
	)...), policy
}

func connectWireServer(t *testing.T, server *grpc.Server, creds credentials.TransportCredentials) (*grpc.ClientConn, func()) {
	t.Helper()
	connect, stop := listenWireServer(t, server)
	return connect(creds), stop
}

func listenWireServer(t *testing.T, server *grpc.Server) (func(credentials.TransportCredentials, ...grpc.DialOption) *grpc.ClientConn, func()) {
	t.Helper()
	listener := bufconn.Listen(64 << 10)
	connect := func(creds credentials.TransportCredentials, opts ...grpc.DialOption) *grpc.ClientConn {
		t.Helper()
		return dial(t, "passthrough:///wire-test", creds, append(opts,
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		)...)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	stop := sync.OnceFunc(func() {
		server.Stop()
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve wire RPC: %v", err)
		}
	})
	t.Cleanup(stop)
	return connect, stop
}

func wireTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}
