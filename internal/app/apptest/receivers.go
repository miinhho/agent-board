package apptest

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func BootstrapAuthority(t *testing.T, store *access.Store) string {
	t.Helper()
	bearer := access.GenerateBearer()
	intent := access.BootstrapIntent{AuthorityID: store.AuthorityID(), RequestID: "bootstrap", CredentialID: "bootstrap-token",
		Principal: identity.Principal{Kind: identity.User, SubjectID: "admin"}}
	out, err := store.Bootstrap(t.Context(), intent, bearer)
	configtest.MustWork(t, err)
	if out.State != access.BootstrapCommitted {
		t.Fatal("fixture credential did not commit")
	}
	return bearer
}

func AddPrincipal(t *testing.T, store *access.Store, admin, id string, kind identity.Kind, namespace string, role access.Role) identity.Principal {
	t.Helper()
	p := identity.Principal{Kind: kind, SubjectID: id}
	_, err := store.CreatePrincipal(t.Context(), admin, "principal-"+id, p)
	configtest.MustWork(t, err)
	_, err = store.SetAssignment(t.Context(), admin, "assignment-"+id, p, namespace, role)
	configtest.MustWork(t, err)
	return p
}

func ServeRPC(t *testing.T, receiver interface {
	Serve(net.Listener) error
	Stop()
}) (string, func()) {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	configtest.MustWork(t, err)
	served := make(chan error, 1)
	go func() { served <- receiver.Serve(listener) }()
	stop := sync.OnceFunc(func() {
		receiver.Stop()
		configtest.MustWork(t, <-served)
	})
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

func Await[T any](t *testing.T, ctx context.Context, c <-chan T) T {
	t.Helper()
	select {
	case result := <-c:
		return result
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}
