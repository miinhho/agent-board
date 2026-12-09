package schemainit

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSQLiteReopensWithNonemptyWAL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox #.db")
	// An empty file may already have WAL mode recorded in its header.
	empty := sqliteFixture(t, path)
	if err := sqliteJournalMode(t.Context(), empty, "wal"); err != nil {
		t.Fatal(err)
	}
	if err := empty.Close(); err != nil {
		t.Fatal(err)
	}

	const schema = `CREATE TABLE inbox_messages (payload TEXT NOT NULL)`
	first := openTestSQLite(t, path, "inbox", schema)
	execTestSQL(t, first, `INSERT INTO inbox_messages VALUES ('uncheckpointed')`)
	if len(sqliteSnapshot(t, path)["-wal"]) == 0 {
		t.Fatal("fixture did not leave uncheckpointed WAL content")
	}
	second := openTestSQLite(t, path, "inbox", schema)
	assertPayload(t, second, `SELECT payload FROM inbox_messages`, "uncheckpointed")
}

func TestSQLiteFailedInstallCanRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.db")
	const schema = `CREATE TABLE inbox_messages (payload TEXT NOT NULL);`
	db, err := OpenSQLite(t.Context(), path, "inbox", schema+`INVALID SQL;`)
	if err == nil {
		_ = db.Close()
		t.Fatal("invalid schema was accepted")
	}
	db = openTestSQLite(t, path, "inbox", schema)
	execTestSQL(t, db, `INSERT INTO inbox_messages VALUES ('installed')`)
	assertPayload(t, db, `SELECT payload FROM inbox_messages`, "installed")
}

func TestSQLiteRefusalPreservesFiles(t *testing.T) {
	for _, tc := range []struct {
		name  string
		role  string
		table string
		wal   bool
		hot   bool
	}{
		{name: "role-prefix", role: "execution", table: "execution_runs"},
		{name: "workspace-legacy", role: "workspace", table: "workspaces", wal: true},
		{name: "legacy-only-in-wal", role: "inbox", table: "inbox_messages", wal: true, hot: true},
		{name: "wrong-version", role: "gateway", table: "gateway_schema_namespace_v2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.db")
			db := sqliteFixture(t, path)
			enableWAL := func() {
				if err := sqliteJournalMode(t.Context(), db, "wal"); err != nil {
					t.Fatal(err)
				}
			}
			if tc.hot {
				enableWAL()
			}
			execTestSQL(t, db, `CREATE TABLE `+tc.table+` (payload TEXT NOT NULL)`)
			if tc.wal && !tc.hot {
				enableWAL()
			}
			execTestSQL(t, db, `INSERT INTO `+tc.table+` VALUES ('preserve me')`)
			before := sqliteSnapshot(t, path)
			if tc.wal && (len(before["-wal"]) == 0 || len(before["-shm"]) == 0) {
				t.Fatal("fixture did not create WAL and SHM sidecars")
			}
			opened, err := OpenSQLite(t.Context(), path, tc.role, `CREATE TABLE unexpected (payload TEXT NOT NULL)`)
			if opened != nil {
				_ = opened.Close()
			}
			if !errors.Is(err, ErrIncompatible) {
				t.Fatalf("legacy open got %v, want ErrIncompatible", err)
			}
			if after := sqliteSnapshot(t, path); !reflect.DeepEqual(after, before) {
				t.Fatal("refused open changed the database or a sidecar")
			}
		})
	}
}

func openTestSQLite(t *testing.T, path, role, schema string) *sql.DB {
	t.Helper()
	db, err := OpenSQLite(t.Context(), path, role, schema)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func sqliteFixture(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func sqliteSnapshot(t *testing.T, path string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte)
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		data, err := os.ReadFile(path + suffix)
		if err == nil {
			files[suffix] = data
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	return files
}

func execTestSQL(t *testing.T, conn Conn, query string) {
	t.Helper()
	if _, err := conn.ExecContext(t.Context(), query); err != nil {
		t.Fatal(err)
	}
}

func assertPayload(t *testing.T, conn Conn, query, want string) {
	t.Helper()
	var got string
	if err := conn.QueryRowContext(t.Context(), query).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("payload = %q, want %q", got, want)
	}
}
