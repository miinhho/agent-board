package grpctransport_test

import (
	"path/filepath"
	"testing"
	"time"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/inbox"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func inboxRPCFixture(t *testing.T, members map[string]identity.Membership, callers ...auth.Credential) func(*testing.T) func(...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	path := filepath.Join(t.TempDir(), "inbox.sqlite")
	return func(t *testing.T) func(...grpc.DialOption) *grpc.ClientConn {
		t.Helper()
		store, err := inboxstorage.OpenSQLite(t.Context(), path)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, store.Close()) })
		server, policy := configuredWireServer(t, callers, members)
		service, err := inbox.NewService(store, 30*time.Second, policy)
		mustWork(t, err)
		inboxv1.RegisterInboxServiceServer(server, grpctransport.NewConfiguredInbox(service))
		dial, _ := listenWireServer(t, server)
		return func(opts ...grpc.DialOption) *grpc.ClientConn { return dial(insecure.NewCredentials(), opts...) }
	}
}

func mustWork(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
