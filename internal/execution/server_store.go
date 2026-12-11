package execution

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

//go:embed schema/mysql.sql
var mysqlSchema string

//go:embed schema/postgres.sql
var postgresSchema string

const postgresInitLock = `SELECT pg_advisory_xact_lock(638203850542001)`

// OpenServerStore opens or initializes Execution in a MySQL or PostgreSQL database.
// The caller owns the pool through Store.Close; no consumers are started.
func OpenServerStore(ctx context.Context, driver, dsn string) (Store, error) {
	initializeRuntimeSchema := func(ctx context.Context, q queries) error {
		if err := ensureCommandStopDispatch(ctx, q); err != nil {
			return err
		}
		return ensureTaskDiscoveryIndex(ctx, q)
	}
	store, err := openServerStore(ctx, driver, dsn, initializeRuntimeSchema)
	if err != nil {
		return nil, err
	}
	if driver == "postgres" {
		// The initial schema callback is skipped when a format marker already exists.
		err := store.write(ctx, func(q queries) error {
			if _, err := q.ExecContext(ctx, postgresInitLock); err != nil {
				return err
			}
			return initializeRuntimeSchema(ctx, q)
		})
		if err != nil {
			return nil, errors.Join(fmt.Errorf("initialize execution discovery and command stop dispatch: %w", err), store.Close())
		}
	}
	return store, nil
}

func openServerStore(ctx context.Context, driver, dsn string, afterMySQLInit func(context.Context, queries) error) (*sqlStore, error) {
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
		if driver == "mysql" && afterMySQLInit != nil {
			return afterMySQLInit(ctx, q)
		}
		return nil
	})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize execution: %w", err), db.Close())
	}
	return &sqlStore{queries: queries{conn: db, driver: driver}, db: db}, nil
}

func initServerSchema(ctx context.Context, q queries, schema string) error {
	if err := execServerSchema(ctx, q, schema); err != nil {
		return err
	}
	_, err := q.insertUnique(ctx, `INSERT INTO execution_capacity (id) VALUES (1)`)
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
