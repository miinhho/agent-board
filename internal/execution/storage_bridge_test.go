package execution

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/execution/internal/storetest"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type InstalledAdapterForTest interface {
	InstalledStore
	TaskInboxConsumer(context.Context, identity.Actor, string) (string, error)
}

var (
	openSQLiteAdapter          func(context.Context, string) (Store, error)
	openServerAdapter          func(context.Context, string, string) (Store, error)
	openInstalledSQLiteAdapter func(context.Context, string) (InstalledAdapterForTest, error)
	openInstalledServerAdapter func(context.Context, string, string) (InstalledAdapterForTest, error)
)

// RegisterStorageForTest breaks the import cycle between the service's white-box
// tests and the adapter which implements its ports.
func RegisterStorageForTest(sqlite func(context.Context, string) (Store, error), server func(context.Context, string, string) (Store, error),
	installedSQLite func(context.Context, string) (InstalledAdapterForTest, error), installedServer func(context.Context, string, string) (InstalledAdapterForTest, error)) {
	openSQLiteAdapter, openServerAdapter = sqlite, server
	openInstalledSQLiteAdapter, openInstalledServerAdapter = installedSQLite, installedServer
}

type testSQLStore struct {
	Store
	db    *sql.DB
	clock atomic.Pointer[func() time.Time]
}

func newTestSQLStore(ctx context.Context, pool *sql.DB, overrideClock bool) (*testSQLStore, *storetest.Fixture, context.Context) {
	s := new(testSQLStore)
	fixture := &storetest.Fixture{UsePool: pool}
	if overrideClock {
		fixture.Clock = func() time.Time {
			if now := s.clock.Load(); now != nil {
				return (*now)()
			}
			return time.Now()
		}
	}
	return s, fixture, storetest.WithFixture(ctx, fixture)
}

func (s *testSQLStore) setClock(now func() time.Time) { s.clock.Store(&now) }

func OpenSQLiteStore(ctx context.Context, path string) (Store, error) {
	s, fixture, ctx := newTestSQLStore(ctx, nil, true)
	var err error
	s.Store, err = openSQLiteAdapter(ctx, path)
	if err != nil {
		return nil, err
	}
	s.db = fixture.DB
	return s, nil
}

func OpenServerStore(ctx context.Context, driver, dsn string) (Store, error) {
	s, fixture, ctx := newTestSQLStore(ctx, nil, true)
	var err error
	s.Store, err = openServerAdapter(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	s.db = fixture.DB
	return s, nil
}

func openServiceForTest(ctx context.Context, path string, cfg Config) (*Service, error) {
	store, err := OpenSQLiteStore(ctx, path)
	if err != nil {
		return nil, err
	}
	s, err := NewService(store, cfg)
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return s, nil
}

func micros(t time.Time) int64 { return t.UnixMicro() }

type WorkloadAssignmentStore struct {
	InstalledAdapterForTest
	store *testSQLStore
}

func OpenInstalledSQLite(ctx context.Context, path string) (*WorkloadAssignmentStore, error) {
	return openInstalledSQLiteFixture(ctx, path, nil)
}

func openInstalledSQLiteFixture(ctx context.Context, path string, pool *sql.DB) (*WorkloadAssignmentStore, error) {
	store, fixture, ctx := newTestSQLStore(ctx, pool, true)
	adapter, err := openInstalledSQLiteAdapter(ctx, path)
	if err != nil {
		return nil, err
	}
	store.Store, store.db = adapter, fixture.DB
	return &WorkloadAssignmentStore{InstalledAdapterForTest: adapter, store: store}, nil
}

func openInstalledServerFixture(ctx context.Context, driver, dsn string) (*WorkloadAssignmentStore, error) {
	store, fixture, ctx := newTestSQLStore(ctx, nil, true)
	adapter, err := openInstalledServerAdapter(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	store.Store, store.db = adapter, fixture.DB
	return &WorkloadAssignmentStore{InstalledAdapterForTest: adapter, store: store}, nil
}

func (s *Service) setTestClock(now func() time.Time) { s.store.(*testSQLStore).setClock(now) }

type installedOpen func(context.Context) (*WorkloadAssignmentStore, error)

func installedServerFixture(t *testing.T, driver string) (string, installedOpen) {
	t.Helper()
	dsn := dbtest.DSN(t, driver)
	return dsn, func(ctx context.Context) (*WorkloadAssignmentStore, error) {
		return openInstalledServerFixture(ctx, driver, dsn)
	}
}

func sqliteAssignmentFixture(t *testing.T) installedOpen {
	t.Helper()
	path := filepath.Join(t.TempDir(), "assignment.db")
	return func(ctx context.Context) (*WorkloadAssignmentStore, error) {
		return OpenInstalledSQLite(ctx, path)
	}
}
