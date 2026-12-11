package schemainit

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// InitServer checks the role format and installs its initial schema under the
// role's initialization lock. MySQL init must be replayable: a marker there
// means the installation was started, not that every DDL statement committed.
func InitServer(ctx context.Context, db *sql.DB, driver, role, postgresLockSQL string, init func(Conn) error) error {
	return initServer(ctx, db, driver, role, role, postgresLockSQL, false, nil, init)
}

// InitInstalledServer admits the selected schema before publishing its format
// marker, under the same initialization lock as InitServer. The lock identity
// is role, even when formatRole selects an incompatible layout. admit runs on
// every open; init runs on new PostgreSQL targets and on every MySQL open.
func InitInstalledServer(ctx context.Context, db *sql.DB, driver, role, formatRole, postgresLockSQL string, admit func(Conn, bool) error, init func(Conn) error) error {
	return initServer(ctx, db, driver, role, formatRole, postgresLockSQL, true, admit, init)
}

func initServer(ctx context.Context, db *sql.DB, driver, role, formatRole, postgresLockSQL string, strict bool, admit func(Conn, bool) error, init func(Conn) error) error {
	if _, err := namespaceFormat(role); err != nil {
		return err
	}
	f, err := namespaceFormat(formatRole)
	if err != nil {
		return err
	}
	if strict && formatRole != role && !strings.HasPrefix(formatRole, role+"_") {
		return fmt.Errorf("schema format %q is not owned by role %q", formatRole, role)
	}
	if role == "execution" && formatRole == role {
		f.incompatiblePrefix = "execution_installed_schema_namespace_v"
	}
	initialize := func(conn Conn, catalog string) error {
		var ownedRole string
		if strict {
			ownedRole = role
		}
		current, err := f.inspectLayout(ctx, conn, catalog, ownedRole)
		if err != nil {
			return err
		}
		if admit != nil {
			if err := admit(conn, current); err != nil {
				return err
			}
		}
		if current && driver == "postgres" {
			return nil
		}
		if !current {
			if strict && driver == "mysql" {
				_, err = conn.ExecContext(ctx, `CREATE TABLE `+f.marker+` (version INTEGER NOT NULL) ENGINE=InnoDB`)
			} else {
				err = f.createMarker(ctx, conn)
			}
			if err != nil {
				return err
			}
		}
		return init(conn)
	}
	switch driver {
	case "postgres":
		return withPostgresLock(ctx, db, postgresLockSQL, func(conn Conn) error {
			return initialize(conn, postgresCatalog)
		})
	case "mysql":
		return withMySQLLock(ctx, db, role, func(conn Conn) error {
			return initialize(conn, mysqlCatalog)
		})
	default:
		return fmt.Errorf("unsupported schema database driver %q", driver)
	}
}

const postgresCatalog = `SELECT c.relname, c.relkind IN ('r', 'p')
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
WHERE n.nspname = pg_catalog.current_schema() AND c.relkind IN ('r', 'p', 'v', 'm', 'f')`

func withPostgresLock(ctx context.Context, db *sql.DB, lockSQL string, init func(Conn) error) error {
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
	if err := init(tx); err != nil {
		return err
	}
	return tx.Commit()
}

const mysqlCatalog = `SELECT table_name, table_type = 'BASE TABLE' FROM information_schema.tables
WHERE table_schema = DATABASE()
  AND (@@lower_case_table_names != 0 OR CAST(table_schema AS BINARY) = CAST(DATABASE() AS BINARY))`

func withMySQLLock(ctx context.Context, db *sql.DB, role string, init func(Conn) error) (err error) {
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
	lock := mysqlLockName(role, database.String)
	var acquired sql.NullInt64
	if err := conn.QueryRowContext(ctx, `SELECT GET_LOCK(?, 10)`, lock).Scan(&acquired); err != nil {
		// The server could have acquired the lock just as the caller was
		// canceled. Never return that session to the pool.
		discard(conn)
		return err
	}
	if !acquired.Valid || acquired.Int64 != 1 {
		return fmt.Errorf("could not acquire MySQL %s schema initialization lock", role)
	}
	defer func() {
		if releaseErr := releaseMySQLLock(ctx, conn, lock); releaseErr != nil {
			discard(conn)
			err = errors.Join(err, releaseErr)
		}
	}()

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
