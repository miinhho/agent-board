package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/internal/storetest"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

const postgresInitLock = `SELECT pg_advisory_xact_lock(638203850542001)`

// OpenServerStore opens or initializes Execution in a MySQL or PostgreSQL database.
// The caller owns the pool through Store.Close; no consumers are started.
func OpenServerStore(ctx context.Context, driver, dsn string) (execution.Store, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	schema := mysqlSchema
	if driver == "postgres" {
		schema = postgresSchema
	}
	err = schemainit.InitServer(ctx, db, driver, "execution", postgresInitLock, func(conn schemainit.Conn) error {
		q := queries{conn: conn, driver: driver}
		if err := initServerSchema(ctx, q, schema); err != nil {
			return err
		}
		if driver == "mysql" {
			return ensureExecutionRuntimeSchema(ctx, q)
		}
		return nil
	})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize execution: %w", err), db.Close())
	}
	store := &sqlStore{queries: queries{conn: db, driver: driver}, db: db}
	if driver == "postgres" {
		if err := store.write(ctx, func(q queries) error {
			if _, err := q.conn.ExecContext(ctx, postgresInitLock); err != nil {
				return err
			}
			return ensureExecutionRuntimeSchema(ctx, q)
		}); err != nil {
			return nil, errors.Join(err, store.Close())
		}
	}
	db, now, err := storetest.Configure(ctx, db, nil)
	if err != nil {
		return nil, err
	}
	store.db, store.conn, store.now = db, db, now
	return store, nil
}

func initServerSchema(ctx context.Context, q queries, schema string) error {
	if err := execServerSchema(ctx, q, schema); err != nil {
		return err
	}
	_, err := q.insertUnique(ctx, qEnsureCapacity)
	return err
}

func execServerSchema(ctx context.Context, q queries, schema string) error {
	for stmt := range strings.SplitSeq(schema, ";") {
		stmt = strings.TrimSpace(stmt)
		if stmt != "" {
			if _, err := q.conn.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	return nil
}
