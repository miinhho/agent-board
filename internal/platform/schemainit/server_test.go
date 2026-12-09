package schemainit

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

const inboxPostgresLock = `SELECT pg_advisory_xact_lock(1933787456, 1)`

func TestServerRefusalPreservesLegacySchema(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			db := openTestServer(t, driver, dbtest.DSN(t, driver))
			execTestSQL(t, db, `CREATE TABLE workspaces (payload VARCHAR(20) NOT NULL)`)
			execTestSQL(t, db, `INSERT INTO workspaces VALUES ('preserve me')`)
			catalog := mysqlCatalog
			if driver == "postgres" {
				catalog = postgresCatalog
			}
			before := serverTableCount(t, db, catalog)
			lock := `SELECT pg_advisory_xact_lock(hashtext('agent-board.workspace.schema'))`
			err := InitServer(t.Context(), db, driver, "workspace", lock, func(conn Conn) error {
				_, err := conn.ExecContext(t.Context(), `CREATE TABLE workspace_unexpected (payload VARCHAR(20))`)
				return err
			})
			if !errors.Is(err, ErrIncompatible) {
				t.Fatalf("legacy open got %v, want ErrIncompatible", err)
			}
			if after := serverTableCount(t, db, catalog); after != before {
				t.Fatalf("refused open changed table count from %d to %d", before, after)
			}
			assertPayload(t, db, `SELECT payload FROM workspaces`, "preserve me")
		})
	}
}

func TestPostgresInitialDDLIsAtomic(t *testing.T) {
	const driver = "postgres"
	dsn := dbtest.DSN(t, driver)
	db := openTestServer(t, driver, dsn)
	const core = `CREATE TABLE inbox_messages (payload VARCHAR(20) NOT NULL)`
	interrupted := errors.New("interrupted initialization after core DDL")
	before := serverTableCount(t, db, postgresCatalog)
	err := InitServer(t.Context(), db, driver, "inbox", inboxPostgresLock, func(conn Conn) error {
		if _, err := conn.ExecContext(t.Context(), core); err != nil {
			return err
		}
		return interrupted
	})
	if !errors.Is(err, interrupted) {
		t.Fatalf("initialization got %v, want interruption", err)
	}
	if after := serverTableCount(t, db, postgresCatalog); after != before {
		t.Fatalf("interrupted initialization left %d tables", after-before)
	}
	initialize := func(conn Conn) error {
		_, err := conn.ExecContext(t.Context(), core)
		return err
	}
	if err := InitServer(t.Context(), db, driver, "inbox", inboxPostgresLock, initialize); err != nil {
		t.Fatal(err)
	}
	execTestSQL(t, db, `INSERT INTO inbox_messages VALUES ('installed')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := openTestServer(t, driver, dsn)
	if err := InitServer(t.Context(), restarted, driver, "inbox", inboxPostgresLock, initialize); err != nil {
		t.Fatal(err)
	}
	assertPayload(t, restarted, `SELECT payload FROM inbox_messages`, "installed")
}

func TestMySQLResumesAfterFirstCoreDDL(t *testing.T) {
	const driver = "mysql"
	dsn := dbtest.DSN(t, driver)
	db := openTestServer(t, driver, dsn)
	const first = `CREATE TABLE IF NOT EXISTS inbox_messages (payload VARCHAR(20) NOT NULL)`
	const second = `CREATE TABLE IF NOT EXISTS inbox_subscriptions (payload VARCHAR(20) NOT NULL)`
	interrupted := errors.New("interrupted initialization after core DDL")
	err := InitServer(t.Context(), db, driver, "inbox", "", func(conn Conn) error {
		if _, err := conn.ExecContext(t.Context(), first); err != nil {
			return err
		}
		return interrupted
	})
	if !errors.Is(err, interrupted) {
		t.Fatalf("initialization got %v, want interruption", err)
	}
	execTestSQL(t, db, `INSERT INTO inbox_messages VALUES ('first DDL survived')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	restarted := openTestServer(t, driver, dsn)
	if err := InitServer(t.Context(), restarted, driver, "inbox", "", func(conn Conn) error {
		if _, err := conn.ExecContext(t.Context(), first); err != nil {
			return err
		}
		_, err := conn.ExecContext(t.Context(), second)
		return err
	}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	assertPayload(t, restarted, `SELECT payload FROM inbox_messages`, "first DDL survived")
	execTestSQL(t, restarted, `INSERT INTO inbox_subscriptions VALUES ('second DDL ran')`)
	assertPayload(t, restarted, `SELECT payload FROM inbox_subscriptions`, "second DDL ran")
}

func TestMySQLCancellationReleasesSessionLock(t *testing.T) {
	const driver = "mysql"
	dsn := dbtest.DSN(t, driver)
	db := openTestServer(t, driver, dsn)
	other := openTestServer(t, driver, dsn)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := InitServer(ctx, db, driver, "inbox", "", func(conn Conn) error {
		var database string
		if err := conn.QueryRowContext(ctx, `SELECT IF(@@lower_case_table_names = 0, DATABASE(), LOWER(DATABASE()))`).Scan(&database); err != nil {
			return err
		}
		key := mysqlLockName("inbox", database)
		var owner sql.NullInt64
		var session int64
		if err := conn.QueryRowContext(ctx, `SELECT IS_USED_LOCK(?), CONNECTION_ID()`, key).Scan(&owner, &session); err != nil {
			return err
		}
		if !owner.Valid || owner.Int64 != session {
			t.Errorf("callback session %d did not own the initializer lock: %v", session, owner)
		}
		var competing sql.NullInt64
		if err := other.QueryRowContext(ctx, `SELECT GET_LOCK(?, 0)`, key).Scan(&competing); err != nil {
			return err
		}
		if !competing.Valid || competing.Int64 != 0 {
			return errors.New("another MySQL session was not excluded from the schema lock")
		}
		waitCtx, stop := context.WithTimeout(ctx, 100*time.Millisecond)
		defer stop()
		waitErr := InitServer(waitCtx, other, driver, "inbox", "", func(Conn) error {
			return errors.New("second initializer ran while first still held the lock")
		})
		if !errors.Is(waitErr, context.DeadlineExceeded) {
			t.Errorf("waiting initializer got %v, want deadline exceeded", waitErr)
		}
		// No canceled SQL call closes the driver session on our behalf.
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("initialization got %v, want context cancellation", err)
	}
	// Keep the original pool alive so a returned session cannot release a
	// leaked lock only because the pool was closed.
	waitCtx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	err = InitServer(waitCtx, other, driver, "inbox", "", func(conn Conn) error {
		_, err := conn.ExecContext(waitCtx, `CREATE TABLE inbox_messages (payload VARCHAR(20) NOT NULL)`)
		return err
	})
	if err != nil {
		t.Fatalf("second session could not initialize after cancellation: %v", err)
	}
	execTestSQL(t, other, `INSERT INTO inbox_messages VALUES ('initialized')`)
	assertPayload(t, other, `SELECT payload FROM inbox_messages`, "initialized")
}

func openTestServer(t *testing.T, driver, dsn string) *sql.DB {
	t.Helper()
	db, err := serverdb.Open(t.Context(), driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func serverTableCount(t *testing.T, db *sql.DB, catalog string) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM (`+catalog+`) AS catalog`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}
