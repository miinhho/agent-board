package execution_test

import (
	"context"
	"database/sql"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

type serverTarget struct{ driver, dsn string }

func (target serverTarget) Driver() string { return target.driver }
func (target serverTarget) Open(ctx context.Context) (*sql.DB, error) {
	return serverdb.Open(ctx, target.driver, target.dsn)
}

func init() {
	execution.RegisterStorageForTest(storage.OpenSQLiteStore, storage.OpenServerStore,
		func(ctx context.Context, path string) (execution.InstalledAdapterForTest, error) {
			return storage.OpenInstalledSQLite(ctx, path)
		}, func(ctx context.Context, driver, dsn string) (execution.InstalledAdapterForTest, error) {
			return storage.OpenInstalledServer(ctx, serverTarget{driver, dsn})
		})
}
