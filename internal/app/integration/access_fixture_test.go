package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

var mustWork = configtest.MustWork

func openAccessFixture(t *testing.T, ctx context.Context, root string) (*access.Store, string) {
	t.Helper()
	path := filepath.Join(root, "access", "access.sqlite")
	lock, err := sqlitestate.Hold(path)
	mustWork(t, err)
	mustWork(t, lock.Close())
	store, err := accessstorage.OpenSQLite(ctx, path)
	mustWork(t, err)
	bearer := access.GenerateBearer()
	out, err := store.Bootstrap(t.Context(), access.BootstrapIntent{
		AuthorityID: store.AuthorityID(), RequestID: "bootstrap", CredentialID: "bootstrap-token",
		Principal: identity.Principal{Kind: identity.User, SubjectID: "admin"},
	}, bearer)
	mustWork(t, err)
	if out.State != access.BootstrapCommitted {
		t.Fatal("fixture credential did not commit")
	}
	return store, bearer
}
