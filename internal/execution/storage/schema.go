package storage

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
)

//go:embed sql/sqlite/schema/01_phase.sql
var installedSQLiteInitializing string

//go:embed sql/sqlite/schema/02_base.sql
var sqliteSchema string

//go:embed sql/sqlite/schema/03_installed.sql
var sqliteAssignmentSchema string

//go:embed sql/sqlite/schema/04_dispatch.sql
var sqliteStopDispatch string

//go:embed sql/sqlite/schema/05_task_index.sql
var sqliteTaskIndex string

//go:embed sql/sqlite/schema/06_stop_index.sql
var sqliteStopIndex string

//go:embed sql/mysql/schema/01_phase.sql
var mysqlInstalledPhase string

//go:embed sql/mysql/schema/02_base.sql
var mysqlSchema string

//go:embed sql/mysql/schema/03_installed.sql
var mysqlAssignmentSchema string

//go:embed sql/mysql/schema/04_dispatch.sql
var mysqlStopDispatch string

//go:embed sql/mysql/schema/05_task_index.sql
var mysqlTaskIndex string

//go:embed sql/mysql/schema/06_stop_index.sql
var mysqlStopIndex string

//go:embed sql/postgres/schema/01_phase.sql
var postgresInstalledPhase string

//go:embed sql/postgres/schema/02_base.sql
var postgresSchema string

//go:embed sql/postgres/schema/03_installed.sql
var postgresAssignmentSchema string

//go:embed sql/postgres/schema/04_dispatch.sql
var postgresStopDispatch string

//go:embed sql/postgres/schema/05_task_index.sql
var postgresTaskIndex string

//go:embed sql/postgres/schema/06_stop_index.sql
var postgresStopIndex string

const taskDiscoveryIndex = "execution_tasks_discovery"

func ensureExecutionRuntimeSchema(ctx context.Context, q queries) error {
	discovery, dispatch, pending := sqliteTaskIndex, sqliteStopDispatch, sqliteStopIndex
	switch q.driver {
	case "mysql":
		discovery, dispatch, pending = mysqlTaskIndex, mysqlStopDispatch, mysqlStopIndex
	case "postgres":
		discovery, dispatch, pending = postgresTaskIndex, postgresStopDispatch, postgresStopIndex
	}
	if err := ensureRuntimeIndex(ctx, q, "execution_tasks", taskDiscoveryIndex, discovery); err != nil {
		return fmt.Errorf("initialize execution Task discovery: %w", err)
	}
	if _, err := q.conn.ExecContext(ctx, dispatch); err != nil {
		return fmt.Errorf("initialize execution command stop dispatch: %w", err)
	}
	if err := ensureRuntimeIndex(ctx, q, "execution_command_stops", "execution_command_stops_pending", pending); err != nil {
		return fmt.Errorf("initialize execution command stop dispatch: %w", err)
	}
	return nil
}

func ensureRuntimeIndex(ctx context.Context, q queries, table, name, ddl string) error {
	if q.driver == "mysql" {
		var found int
		err := q.conn.QueryRowContext(ctx, `SELECT 1 FROM information_schema.statistics
			WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? LIMIT 1`, table, name).Scan(&found)
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	_, err := q.conn.ExecContext(ctx, ddl)
	return err
}
