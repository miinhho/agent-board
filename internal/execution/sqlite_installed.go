package execution

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

const installedSQLiteRole = "execution_installed"

const installedSQLiteInitializing = `
CREATE TABLE execution_installed_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    phase TEXT NOT NULL CHECK (phase IN ('initializing', 'ready'))
);
INSERT INTO execution_installed_format (id, phase) VALUES (1, 'initializing');`

const installedRunWorkloads = `CREATE TABLE execution_run_workloads (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES execution_runs (id),
    workload_id TEXT NOT NULL CHECK (workload_id <> '')
);`

// OpenInstalledSQLite opens only a pristine or installed Execution database.
// The caller must hold the database directory for the lifetime of the store.
func OpenInstalledSQLite(ctx context.Context, path string) (*WorkloadAssignmentStore, error) {
	if path == "" || path == ":memory:" {
		return nil, ErrInvalid
	}
	// The role marker excludes both legacy and opt-in assignment databases
	// before a writable connection. The initializer atomically publishes that
	// marker together with the initializing phase on a pristine target.
	db, err := schemainit.OpenSQLite(ctx, path, installedSQLiteRole, installedSQLiteInitializing)
	if err != nil {
		return nil, err
	}
	store := &sqlStore{queries: queries{conn: db}, db: db, now: time.Now, installed: true}
	if err := store.write(ctx, func(q queries) error {
		return finishInstalledSQLite(ctx, q)
	}); err != nil {
		return nil, errors.Join(fmt.Errorf("open installed Execution: %w", err), store.Close())
	}
	return &WorkloadAssignmentStore{store: store}, nil
}

func finishInstalledSQLite(ctx context.Context, q queries) error {
	var phase string
	if err := q.QueryRowContext(ctx, `SELECT phase FROM execution_installed_format WHERE id = 1`).Scan(&phase); err != nil {
		return fmt.Errorf("read installed format: %w: %w", schemainit.ErrIncompatible, err)
	}
	switch phase {
	case "ready":
		current, err := sqliteAssignmentCurrent(ctx, q)
		if err != nil {
			return err
		}
		if !current {
			return fmt.Errorf("installed assignment format missing: %w", schemainit.ErrIncompatible)
		}
		return verifyRunWorkloads(ctx, q)
	case "initializing":
		var unexpected bool
		if err := q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
			WHERE name NOT IN ('execution_installed_schema_namespace_v1', 'execution_installed_format'))`).Scan(&unexpected); err != nil {
			return err
		}
		if unexpected {
			return fmt.Errorf("unexpected schema in initializing installed Execution: %w", schemainit.ErrIncompatible)
		}
		if _, err := q.ExecContext(ctx, sqliteSchema+sqliteAssignmentSchema+installedRunWorkloads); err != nil {
			return err
		}
		if err := recordAssignmentFormat(ctx, q); err != nil {
			return err
		}
		if err := ensureExecutionRuntimeSchema(ctx, q); err != nil {
			return err
		}
		_, err := q.ExecContext(ctx, `UPDATE execution_installed_format SET phase = 'ready' WHERE id = 1`)
		return err
	default:
		return fmt.Errorf("unrecognized installed Execution phase: %w", schemainit.ErrIncompatible)
	}
}
