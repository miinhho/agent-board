package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

func forAccessEngines(t *testing.T, run func(*testing.T, string, func() *testStore)) {
	t.Helper()
	t.Parallel()
	for _, engine := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			if engine == "sqlite" {
				path := filepath.Join(t.TempDir(), "access.sqlite")
				run(t, engine, func() *testStore { return openStore(t, path) })
				return
			}
			dsn := dbtest.DSN(t, engine)
			pristine, err := OpenServer(t.Context(), engine, dsn)
			mustOK(t, err)
			pin := pristine.AuthorityID()
			mustOK(t, pristine.Close())
			run(t, engine, func() *testStore {
				t.Helper()
				b, err := openTestServer(t.Context(), engine, dsn, pin)
				mustOK(t, err)
				t.Cleanup(func() { _ = b.Close() })
				return useBackend(b)
			})
		})
	}
}

func openTestServer(ctx context.Context, engine, dsn, pin string) (*backend, error) {
	q, schema, err := serverDialect(engine)
	if err != nil {
		return nil, err
	}
	db, err := serverdb.Open(ctx, engine, dsn)
	if err != nil {
		return nil, err
	}
	return openServer(ctx, db, engine, schema, q, pin, false, nil)
}

func interruptAudit(t *testing.T, engine string, db *sql.DB) func() {
	t.Helper()
	ctx := t.Context()
	var create, drop string
	switch engine {
	case "sqlite":
		create = `CREATE TRIGGER interrupt_audit BEFORE INSERT ON access_audit
BEGIN SELECT RAISE(ABORT, 'interrupt audit'); END`
		drop = `DROP TRIGGER interrupt_audit`
	case "mysql":
		create = `CREATE TRIGGER interrupt_audit BEFORE INSERT ON access_audit FOR EACH ROW
SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'interrupt audit'`
		drop = `DROP TRIGGER interrupt_audit`
	case "postgres":
		_, err := db.ExecContext(ctx, `CREATE FUNCTION interrupt_audit() RETURNS trigger
LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'interrupt audit'; END; $$`)
		mustOK(t, err)
		create = `CREATE TRIGGER interrupt_audit BEFORE INSERT ON access_audit FOR EACH ROW EXECUTE FUNCTION interrupt_audit()`
		drop = `DROP TRIGGER interrupt_audit ON access_audit`
	default:
		t.Fatal("unsupported audit fault fixture", engine)
	}
	_, err := db.ExecContext(ctx, create)
	mustOK(t, err)
	return func() {
		t.Helper()
		_, err := db.ExecContext(ctx, drop)
		mustOK(t, err)
		if engine == "postgres" {
			_, err := db.ExecContext(ctx, `DROP FUNCTION interrupt_audit()`)
			mustOK(t, err)
		}
	}
}

func TestAccessServerRefusesIncompatibleAuthority(t *testing.T) {
	t.Parallel()
	for _, engine := range []string{"mysql", "postgres"} {
		t.Run(engine, func(t *testing.T) {
			ctx, dsn := t.Context(), dbtest.DSN(t, engine)
			if b, err := openTestServer(ctx, engine, dsn, "claimed"); b != nil || err == nil {
				t.Fatalf("installed open admitted an absent authority: %v", err)
			}
			db, err := serverdb.Open(ctx, engine, dsn)
			mustOK(t, err)
			t.Cleanup(func() { _ = db.Close() })
			// An installed open may neither publish a format marker nor create a
			// different authority. Provisioning afterwards owns the first write.
			var tables int
			schema := `current_schema()`
			if engine == "mysql" {
				schema = `DATABASE()`
			}
			mustOK(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = `+schema).Scan(&tables))
			if tables != 0 {
				t.Fatal("refused installed open created a table")
			}
			fresh, err := OpenServer(ctx, engine, dsn)
			mustOK(t, err)
			pin := fresh.AuthorityID()
			mustOK(t, fresh.Close())
			b, err := openTestServer(ctx, engine, dsn, "not-"+pin)
			if b != nil {
				_ = b.Close()
				t.Fatal("wrong pin opened a usable authority")
			}
			wantError(t, err, access.ErrAuthorityMismatch)
			b, err = openTestServer(ctx, engine, dsn, pin)
			mustOK(t, err)
			wantError(t, useBackend(b).CheckEnrolled(ctx), access.ErrBootstrapRequired)
			mustOK(t, b.Close())
			_, err = db.ExecContext(ctx, `ALTER TABLE access_namespaces ADD COLUMN incompatible SMALLINT`)
			mustOK(t, err)
			b, err = openTestServer(ctx, engine, dsn, pin)
			if b != nil {
				_ = b.Close()
				t.Fatal("incompatible schema opened a usable authority")
			}
			wantError(t, err, schemainit.ErrIncompatible)
			_, err = db.ExecContext(ctx, `ALTER TABLE access_namespaces DROP COLUMN incompatible`)
			mustOK(t, err)
			fresh, err = OpenServer(ctx, engine, dsn)
			mustOK(t, err)
			if fresh.AuthorityID() != pin {
				t.Fatalf("%s provisioning changed the authority after a refused open", engine)
			}
			mustOK(t, fresh.Close())
		})
	}
}
