package schemainit

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// InitServer checks the role format and installs its initial schema under the
// role's initialization lock. MySQL init must be replayable: a marker there
// means the installation was started, not that every DDL statement committed.
func InitServer(ctx context.Context, db *sql.DB, driver, role, postgresLockSQL string, init func(Conn) error) error {
	f, err := namespaceFormat(role)
	if err != nil {
		return err
	}
	switch driver {
	case "postgres":
		return f.initPostgres(ctx, db, postgresLockSQL, init)
	case "mysql":
		return f.initMySQL(ctx, db, init)
	default:
		return fmt.Errorf("unsupported schema database driver %q", driver)
	}
}

const postgresCatalog = `SELECT c.relname, c.relkind IN ('r', 'p')
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
WHERE n.nspname = pg_catalog.current_schema() AND c.relkind IN ('r', 'p', 'v', 'm', 'f')`

func (f format) initPostgres(ctx context.Context, db *sql.DB, lockSQL string, init func(Conn) error) error {
	// A waiter must see the transaction that installed the schema before
	// releasing the advisory lock, even if the DSN has a different default.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, lockSQL); err != nil {
		return err
	}
	current, err := f.inspect(ctx, tx, postgresCatalog)
	if err != nil || current {
		return err
	}
	if err := f.createMarker(ctx, tx); err != nil {
		return err
	}
	if err := init(tx); err != nil {
		return err
	}
	return tx.Commit()
}

const mysqlCatalog = `SELECT table_name, table_type = 'BASE TABLE' FROM information_schema.tables
WHERE table_schema = DATABASE()
  AND (@@lower_case_table_names != 0 OR CAST(table_schema AS BINARY) = CAST(DATABASE() AS BINARY))`

func (f format) initMySQL(ctx context.Context, db *sql.DB, init func(Conn) error) (err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	var database sql.NullString
	if err := conn.QueryRowContext(ctx, `SELECT IF(@@lower_case_table_names = 0, DATABASE(), LOWER(DATABASE()))`).Scan(&database); err != nil {
		return err
	}
	if !database.Valid {
		return errors.New("MySQL schema initialization requires a database in the DSN")
	}
	lock := mysqlLockName(f.role, database.String)
	var acquired sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT GET_LOCK(?, 10)`, lock).Scan(&acquired); err != nil {
		// The server could have acquired the lock just as the caller was
		// canceled. Never return that session to the pool.
		discard(conn)
		return err
	}
	if !acquired.Valid || acquired.Int64 != 1 {
		return fmt.Errorf("could not acquire MySQL %s schema initialization lock", f.role)
	}
	defer func() {
		if releaseErr := releaseMySQLLock(ctx, conn, lock); releaseErr != nil {
			discard(conn)
			err = errors.Join(err, releaseErr)
		}
	}()

	current, err := f.inspect(ctx, conn, mysqlCatalog)
	if err != nil {
		return err
	}
	if !current {
		if err := f.createMarker(ctx, conn); err != nil {
			return err
		}
	}
	return init(conn)
}

func mysqlLockName(role, database string) string {
	key := sha256.Sum256([]byte("agent-board.schema:" + role + ":" + database))
	return hex.EncodeToString(key[:])
}

func releaseMySQLLock(ctx context.Context, conn *sql.Conn, lock string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	var released sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT RELEASE_LOCK(?)`, lock).Scan(&released); err != nil {
		return fmt.Errorf("release MySQL schema initialization lock: %w", err)
	}
	if !released.Valid || released.Int64 != 1 {
		return errors.New("MySQL schema initialization lock was not released")
	}
	return nil
}

func discard(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}
