package storage

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

//go:embed sql/sqlite/schema.sql
var sqliteSchema string

//go:embed sql/mysql/schema.sql
var mysqlSchema string

//go:embed sql/postgres/schema.sql
var postgresSchema string

type registryReader struct {
	db     *sql.DB
	driver string
}

func (s registryReader) Close() error { return s.db.Close() }

type SQLiteStore struct{ registryReader }
type ServerStore struct{ registryReader }

var (
	_ gateway.DirectStore = (*SQLiteStore)(nil)
	_ gateway.DirectStore = (*ServerStore)(nil)
)

func OpenSQLite(ctx context.Context, path string) (*SQLiteStore, error) {
	if path == "" || path == ":memory:" {
		return nil, fmt.Errorf("%w: gateway SQLite requires a database file", gateway.ErrInvalid)
	}
	db, err := schemainit.OpenSQLite(ctx, path, "gateway", sqliteSchema+"\n"+sqlitePublishedRevisionIndex+"\n"+createGrantPageIndex)
	if err != nil {
		return nil, err
	}
	if err := ensureSQLitePublishedRevisionIndex(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("prepare gateway publication index: %w", err), db.Close())
	}
	if err := ensureSQLiteGrantPageIndex(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("prepare gateway grant index: %w", err), db.Close())
	}
	return &SQLiteStore{registryReader{db: db, driver: "sqlite"}}, nil
}

func OpenServerStore(ctx context.Context, driver, dsn string) (*ServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	return openServerStore(ctx, db, driver, false)
}

// OpenInstalledServer opens a dedicated pristine or compatible Gateway database.
func OpenInstalledServer(ctx context.Context, connector serverdb.Connector) (*ServerStore, error) {
	db, err := connector.Open(ctx)
	if err != nil {
		return nil, err
	}
	return openServerStore(ctx, db, connector.Driver(), true)
}

func openServerStore(ctx context.Context, db *sql.DB, driver string, installed bool) (*ServerStore, error) {
	schema := mysqlSchema
	if driver == "postgres" {
		schema = postgresSchema
	}
	init := func(conn schemainit.Conn) error {
		for statement := range strings.SplitSeq(schema, ";") {
			if q := strings.TrimSpace(statement); q != "" {
				if _, err := conn.ExecContext(ctx, q); err != nil {
					return err
				}
			}
		}
		return ensureGrantPageIndex(ctx, conn, driver)
	}
	var err error
	if installed {
		err = schemainit.InitInstalledServer(ctx, db, driver, "gateway", "gateway", gatewayPostgresSchemaLock, nil, init)
	} else {
		err = schemainit.InitServer(ctx, db, driver, "gateway", gatewayPostgresSchemaLock, init)
	}
	if err == nil && driver == "postgres" {
		err = ensurePostgresGatewayIndex(ctx, db)
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize gateway schema: %w", err), db.Close())
	}
	return &ServerStore{registryReader{db: db, driver: driver}}, nil
}

func inTransaction(ctx context.Context, db *sql.DB, options *sql.TxOptions, apply func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := apply(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func requireChange(res sql.Result, err, absent error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return absent
	}
	return err
}

func classifyLookup(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return gateway.ErrNotFound
	}
	return err
}

func uniqueViolation(err error) bool {
	var my *mysql.MySQLError
	var pg *pgconn.PgError
	return errors.As(err, &my) && my.Number == 1062 || errors.As(err, &pg) && pg.Code == "23505"
}

func foreignKeyError(err error) error {
	var my *mysql.MySQLError
	var pg *pgconn.PgError
	var sq *sqlite.Error
	if errors.As(err, &my) && my.Number == 1452 || errors.As(err, &pg) && pg.Code == "23503" || errors.As(err, &sq) && sq.Code() == sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY {
		return gateway.ErrNotFound
	}
	return err
}

func flag(v bool) int16 {
	if v {
		return 1
	}
	return 0
}
