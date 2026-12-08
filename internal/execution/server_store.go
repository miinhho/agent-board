package execution

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

//go:embed mysql.sql
var mysqlSchema string

//go:embed postgres.sql
var postgresSchema string

// OpenServerStore opens or initializes Execution in a MySQL or PostgreSQL database.
// The caller owns the pool through Store.Close; no consumers are started.
func OpenServerStore(ctx context.Context, driver, dsn string) (Store, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	s := &sqlStore{queries: queries{conn: db, driver: driver}, db: db, now: time.Now}
	var migrateErr error
	if driver == "postgres" {
		migrateErr = s.write(ctx, func(tx queries) error {
			// Concurrent CREATE TABLE IF NOT EXISTS can race PostgreSQL's catalog insertion.
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(638203850542001)`); err != nil {
				return err
			}
			return migrateServer(ctx, tx, postgresSchema)
		})
	} else {
		// MySQL commits each DDL statement. Each table, including its indexes and
		// constraints, is installed atomically so an interrupted migration can resume.
		migrateErr = migrateServer(ctx, s.queries, mysqlSchema)
	}
	if migrateErr != nil {
		return nil, errors.Join(fmt.Errorf("migrate execution: %w", migrateErr), db.Close())
	}
	return s, nil
}

func migrateServer(ctx context.Context, q queries, schema string) error {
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
