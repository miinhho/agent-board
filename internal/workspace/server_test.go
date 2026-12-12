package workspace_test

import (
	"context"
	"database/sql"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

type durableStore interface {
	workspace.Store
	SetProvider(context.Context, string) error
	PinProviderOrigin(context.Context, string, string) error
	io.Closer
}

type storeFixture struct{ driver, dsn string }

func runWorkspaceStores(t *testing.T, test func(*testing.T, storeFixture)) {
	t.Helper()
	t.Run("sqlite", func(t *testing.T) {
		test(t, storeFixture{"sqlite", filepath.Join(t.TempDir(), "workspace.db")})
	})
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) { test(t, storeFixture{driver, dbtest.DSN(t, driver)}) })
	}
}

func (f storeFixture) open(t *testing.T) durableStore {
	t.Helper()
	var s durableStore
	var err error
	if f.driver == "sqlite" {
		s, err = workspacestorage.OpenSQLite(t.Context(), f.dsn)
	} else {
		s, err = workspacestorage.OpenServerStore(t.Context(), f.driver, f.dsn)
	}
	requireError(t, err, nil)
	t.Cleanup(func() { closeWorkspace(t, s) })
	return s
}

func (f storeFixture) service(t *testing.T, provider workspace.Provider) (durableStore, *workspace.Service) {
	t.Helper()
	store := f.open(t)
	service, err := workspace.NewService(store, provider, policy)
	requireError(t, err, nil)
	t.Cleanup(service.StopObservers)
	return store, service
}

func TestServerStoreConcurrentOpenAndProviderSelection(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			dsn := dbtest.DSN(t, driver)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			type result struct {
				store    *workspacestorage.ServerStore
				provider string
				err      error
			}
			start := make(chan struct{})
			opened, selected := make(chan result, 2), make(chan result, 2)
			for _, name := range []string{"opensandbox", "cubesandbox"} {
				go func() {
					<-start
					store, err := workspacestorage.OpenServerStore(ctx, driver, dsn)
					opened <- result{store, name, err}
				}()
			}
			close(start)
			choose := make(chan struct{})
			var replicas [2]result
			for i := range replicas {
				replicas[i] = <-opened
				if replicas[i].store != nil {
					s := replicas[i].store
					t.Cleanup(func() { closeWorkspace(t, s) })
				}
			}
			for _, r := range replicas {
				requireError(t, r.err, nil)
			}
			for _, r := range replicas {
				go func() {
					<-choose
					r.err = r.store.SetProvider(ctx, r.provider)
					selected <- r
				}()
			}
			close(choose)
			a, b := <-selected, <-selected
			if a.err != nil {
				a, b = b, a
			}
			if a.err != nil || b.err == nil {
				t.Fatalf("provider selection must have exactly one winner: %s: %v; %s: %v", a.provider, a.err, b.provider, b.err)
			}
			closeWorkspace(t, a.store)
			closeWorkspace(t, b.store)
			s, err := workspacestorage.OpenServerStore(ctx, driver, dsn)
			requireError(t, err, nil)
			t.Cleanup(func() { closeWorkspace(t, s) })
			requireError(t, s.SetProvider(ctx, a.provider), nil)
			if s.SetProvider(ctx, b.provider) == nil {
				t.Fatal("reopening an empty store erased its provider binding")
			}
		})
	}
}

func TestProviderOriginPin(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := t.Context()
		a, b := db.open(t), db.open(t)
		requireError(t, a.SetProvider(ctx, "opensandbox"), nil)
		const originA, originB = "https://sandbox-a.example", "https://sandbox-b.example"
		type outcome struct {
			origin string
			err    error
		}
		start, results := make(chan struct{}), make(chan outcome, 2)
		for origin, store := range map[string]durableStore{originA: a, originB: b} {
			go func() {
				<-start
				results <- outcome{origin, store.PinProviderOrigin(ctx, "opensandbox", origin)}
			}()
		}
		close(start)
		winner, refused := <-results, <-results
		if winner.err != nil {
			winner, refused = refused, winner
		}
		requireError(t, winner.err, nil)
		requireError(t, refused.err, workspace.ErrProviderMismatch)
		closeWorkspace(t, a)
		closeWorkspace(t, b)

		reopened := db.open(t)
		requireError(t, reopened.PinProviderOrigin(ctx, "opensandbox", winner.origin), nil)
		requireError(t, reopened.PinProviderOrigin(ctx, "opensandbox", refused.origin), workspace.ErrProviderMismatch)
		if err := reopened.SetProvider(ctx, "opensandbox"); err == nil {
			t.Fatal("a kind-only restart accepted a pinned store")
		}
	})
}

func TestProviderOriginRefusesMissingServerSlot(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			dsn := dbtest.DSN(t, driver)
			store, err := workspacestorage.OpenServerStoreWithCreatePolicy(ctx, driver, dsn)
			requireError(t, err, nil)
			closeWorkspace(t, store)
			pool, err := serverdb.Open(ctx, driver, dsn)
			requireError(t, err, nil)
			_, err = pool.ExecContext(ctx, "DELETE FROM workspace_provider WHERE slot = 1")
			closeWorkspace(t, pool)
			requireError(t, err, nil)

			reopened, err := workspacestorage.OpenServerStoreWithCreatePolicy(ctx, driver, dsn)
			requireError(t, err, nil)
			t.Cleanup(func() { closeWorkspace(t, reopened) })
			requireError(t, reopened.PinProviderOrigin(ctx, "opensandbox", "https://sandbox-a.example"), sql.ErrNoRows)
		})
	}
}

func TestProviderOriginRefusesPopulatedLegacyStore(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := t.Context()
		store := db.open(t)
		requireError(t, store.SetProvider(ctx, "opensandbox"), nil)
		reserved, err := store.Reserve(ctx, workspace.Record{
			ID: "legacy", Owner: owner, Request: workspace.CreateRequest{
				OperationID: "legacy", Image: policy.DefaultImage, TTL: policy.DefaultTTL,
			}, Image: policy.DefaultImage,
		})
		requireError(t, err, nil)
		if !reserved {
			t.Fatal("legacy operation was not reserved")
		}
		const origin = "https://sandbox-a.example"
		requireError(t, store.PinProviderOrigin(ctx, "opensandbox", origin), workspace.ErrProviderUnpinned)
		_, err = store.Bind(ctx, "legacy", workspace.Runtime{ID: "old", ExpiresAt: time.Now().Add(time.Minute)})
		requireError(t, err, nil)
		requireError(t, store.PinProviderOrigin(ctx, "opensandbox", origin), workspace.ErrProviderUnpinned)
		requireError(t, store.MarkDeleted(ctx, "legacy"), nil)
		closeWorkspace(t, store)

		reopened := db.open(t)
		requireError(t, reopened.PinProviderOrigin(ctx, "opensandbox", origin), workspace.ErrProviderUnpinned)
		requireError(t, reopened.SetProvider(ctx, "opensandbox"), nil)
	})
}

func TestWorkspaceOpaqueBindings(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := t.Context()
		a, b := db.open(t), db.open(t)
		actor := identity.Actor{Namespace: "west", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner\x00one"}}
		record := workspace.Record{ID: "space", Owner: actor, Request: workspace.CreateRequest{OperationID: strings.Repeat("名", 2048)}}
		won, err := a.Reserve(ctx, record)
		if !won || err != nil {
			t.Fatalf("initial reservation: won=%t, err=%v", won, err)
		}
		for _, wrong := range []identity.Actor{
			{Namespace: strings.ToUpper(actor.Namespace), Principal: identity.Principal{Kind: identity.User, SubjectID: actor.SubjectID}},
			{Namespace: actor.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: actor.SubjectID + " "}},
			{Namespace: "east", Principal: actor.Principal},
		} {
			_, err := b.FindWorkspace(ctx, wrong, record.ID)
			requireError(t, err, workspace.ErrNotFound)
			_, err = b.FindOperation(ctx, wrong, record.Request.OperationID)
			requireError(t, err, workspace.ErrNotFound)
		}
		_, err = b.FindWorkspace(ctx, actor, record.ID+"\x00other")
		requireError(t, err, workspace.ErrNotFound)
		binding := workspace.Runtime{ID: strings.Repeat("opaque-ABC", 1024) + "\x00private", ExpiresAt: time.Now().Add(time.Hour).UTC()}
		_, err = a.Bind(ctx, record.ID, binding)
		requireError(t, err, nil)
		if err := b.ReleaseReservation(ctx, record.ID); err == nil {
			t.Fatal("released a bound sandbox")
		}
		replay := binding
		replay.ExpiresAt = replay.ExpiresAt.Add(time.Hour)
		expiry, err := b.Bind(ctx, record.ID, replay)
		if err != nil || !expiry.Equal(binding.ExpiresAt) {
			t.Fatalf("replay changed original expiration: %v, %v", expiry, err)
		}
		replay.ID += " "
		if _, err := b.Bind(ctx, record.ID, replay); err == nil {
			t.Fatal("replay replaced the original provider binding")
		}
		got, err := a.FindOperation(ctx, actor, record.Request.OperationID)
		if err != nil || got.Owner != actor || got.ProviderID != binding.ID || !got.ExpiresAt.Equal(binding.ExpiresAt) {
			t.Fatalf("lost opaque owner, provider binding or original expiration: %v", err)
		}
	})
}

func TestCommandStopBeforeHandle(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := t.Context()
		launcher, stopper := db.open(t), db.open(t)
		attempt := strings.Repeat("attempt/", 1024)
		type result struct {
			won bool
			err error
		}
		start, results := make(chan struct{}), make(chan result, 2)
		for _, replica := range []durableStore{launcher, stopper} {
			go func() {
				<-start
				won, err := replica.ReserveCommand(ctx, "space-a", attempt)
				results <- result{won, err}
			}()
		}
		close(start)
		a, b := <-results, <-results
		if a.err != nil || b.err != nil || a.won == b.won {
			t.Fatalf("competing launches: %+v and %+v", a, b)
		}
		handle, exited, err := stopper.StopCommand(ctx, "space-a", attempt)
		if err != nil || handle != "" || exited {
			t.Fatalf("stop while handle is pending = %q, %t, %v", handle, exited, err)
		}
		const original = "Opaque/Handle\x00尾 "
		stopping, err := launcher.BindCommand(ctx, "space-a", attempt, original)
		if err != nil || !stopping {
			t.Fatalf("late init lost the stop request: %t, %v", stopping, err)
		}
		if _, err := stopper.BindCommand(ctx, "space-a", attempt, "wrong"); err == nil {
			t.Fatal("duplicate init replaced the original handle")
		}
		for _, sibling := range []struct{ space, attempt string }{{"space-b", attempt}, {"space-a", attempt + " "}} {
			won, err := launcher.ReserveCommand(ctx, sibling.space, sibling.attempt)
			if !won || err != nil {
				t.Fatalf("sibling launch: won=%t, err=%v", won, err)
			}
			stopping, err := launcher.BindCommand(ctx, sibling.space, sibling.attempt, "sibling")
			if err != nil || stopping {
				t.Fatalf("sibling inherited stop: %t, %v", stopping, err)
			}
			requireError(t, launcher.CommandExited(ctx, sibling.space, sibling.attempt), nil)
		}
		const fenced = "stop-before-launch"
		handle, exited, err = stopper.StopCommand(ctx, "space-a", fenced)
		if err != nil || handle != "" || !exited {
			t.Fatalf("stop before reservation = %q, %t, %v", handle, exited, err)
		}
		closeWorkspace(t, launcher)
		closeWorkspace(t, stopper)
		reopened := db.open(t)
		handle, exited, err = reopened.StopCommand(ctx, "space-a", attempt)
		if err != nil || handle != original || exited {
			t.Fatalf("restart returned another command's evidence: %q, %t, %v", handle, exited, err)
		}
		requireError(t, reopened.CommandExited(ctx, "space-a", attempt), nil)
		handle, exited, err = reopened.StopCommand(ctx, "space-a", attempt)
		if err != nil || handle != original || !exited {
			t.Fatalf("confirmed stop = %q, %t, %v", handle, exited, err)
		}
		won, err := reopened.ReserveCommand(ctx, "space-a", fenced)
		if err != nil || won {
			t.Fatalf("restart lost the no-start fence: won=%t, err=%v", won, err)
		}
		_, err = reopened.BindCommand(ctx, "space-a", fenced, "impossible")
		requireError(t, err, workspace.ErrNotFound)
		handle, exited, err = reopened.StopCommand(ctx, "space-a", fenced)
		if err != nil || handle != "" || !exited {
			t.Fatalf("binding overwrote no-start evidence: %q, %t, %v", handle, exited, err)
		}
	})
}
