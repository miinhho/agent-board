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

// OpenServerStore opens or initializes Execution in a MySQL or PostgreSQL database.
// The caller owns the pool through Store.Close; no consumers are started.
func OpenServerStore(ctx context.Context, driver, dsn string) (Store, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	schema := mysqlSchema
	if driver == "postgres" {
		schema = postgresSchema
	}
	err = schemainit.InitServer(ctx, db, driver, "execution", `SELECT pg_advisory_xact_lock(638203850542001)`, func(conn schemainit.Conn) error {
		return initServerSchema(ctx, queries{conn: conn, driver: driver}, schema)
	})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize execution: %w", err), db.Close())
	}
	return &sqlStore{queries: queries{conn: db, driver: driver}, db: db}, nil
}

func initServerSchema(ctx context.Context, q queries, schema string) error {
	for stmt := range strings.SplitSeq(schema, ";") {
		stmt = strings.TrimSpace(stmt)
		if stmt != "" {
			if _, err := q.conn.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	_, err := q.insertUnique(ctx, `INSERT INTO execution_capacity (id) VALUES (1)`)
	return err
}
