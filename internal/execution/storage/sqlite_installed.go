package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/internal/storetest"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

const installedSQLiteRole = "execution_installed"

// OpenInstalledSQLite opens only a pristine or installed Execution database.
// The caller must hold the database directory for the lifetime of the store.
func OpenInstalledSQLite(ctx context.Context, path string) (*WorkloadAssignmentStore, error) {
	if path == "" || path == ":memory:" {
		return nil, execution.ErrInvalid
	}
	// The role marker excludes other database formats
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
	db, now, err := storetest.Configure(ctx, db, time.Now)
	if err != nil {
		return nil, err
	}
	store.db, store.conn, store.now = db, db, now
	return &WorkloadAssignmentStore{sqlStore: store}, nil
}

func finishInstalledSQLite(ctx context.Context, q queries) error {
	var phase string
	if err := q.one(ctx, qInstalledSQLitePhase).Scan(&phase); err != nil {
		return fmt.Errorf("read installed format: %w: %w", schemainit.ErrIncompatible, err)
	}
	switch phase {
	case "ready":
		var valid bool
		if err := q.one(ctx, qVerifyAssignmentFormat, workloadAssignmentVersion).Scan(&valid); err != nil {
			return fmt.Errorf("read installed assignment format: %w: %w", schemainit.ErrIncompatible, err)
		}
		if !valid {
			return fmt.Errorf("invalid installed assignment format: %w", schemainit.ErrIncompatible)
		}
		return verifyRunWorkloads(ctx, q)
	case "initializing":
		var unexpected bool
		if err := q.conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM main.sqlite_schema
			WHERE name NOT IN ('execution_installed_schema_namespace_v1', 'execution_installed_format'))`).Scan(&unexpected); err != nil {
			return err
		}
		if unexpected {
			return fmt.Errorf("unexpected schema in initializing installed Execution: %w", schemainit.ErrIncompatible)
		}
		if _, err := q.conn.ExecContext(ctx, sqliteSchema+sqliteAssignmentSchema); err != nil {
			return err
		}
		if err := recordAssignmentFormat(ctx, q); err != nil {
			return err
		}
		if err := ensureExecutionRuntimeSchema(ctx, q); err != nil {
			return err
		}
		_, err := q.exec(ctx, qPublishSQLiteFormat)
		return err
	default:
		return fmt.Errorf("unrecognized installed Execution phase: %w", schemainit.ErrIncompatible)
	}
}
