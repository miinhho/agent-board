package dbtest

import (
	"database/sql"
	"net/url"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

func TestIsolatedDatabase(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			for range 2 {
				db, err := serverdb.Open(t.Context(), driver, DSN(t, driver))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := db.Close(); err != nil {
						t.Error(err)
					}
				})
				if _, err := db.ExecContext(t.Context(), "CREATE TABLE isolated (id INTEGER PRIMARY KEY)"); err != nil {
					t.Fatalf("fixtures share a table namespace: %v", err)
				}
			}
		})
	}
}

func TestPostgresRejectsUnsupportedDatabaseEncodingBeforeMigration(t *testing.T) {
	dsn := createDatabase(t, "postgres", " WITH TEMPLATE template0 ENCODING 'LATIN1' LOCALE 'C'")
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	query := u.Query()
	query.Set("search_path", "workspace_test")
	query.Set("client_encoding", "UTF8")
	u.RawQuery = query.Encode()
	dsn = u.String()

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA workspace_test"); err != nil {
		t.Fatal(err)
	}
	var serverEncoding, clientEncoding, schema string
	if err := db.QueryRowContext(ctx, `SELECT current_setting('server_encoding'),
		current_setting('client_encoding'), current_schema()`).Scan(&serverEncoding, &clientEncoding, &schema); err != nil {
		t.Fatal(err)
	}
	if serverEncoding != "LATIN1" || clientEncoding != "UTF8" || schema != "workspace_test" {
		t.Fatalf("fixture server encoding=%q, client encoding=%q, schema=%q", serverEncoding, clientEncoding, schema)
	}

	store, err := workspacestorage.OpenServerStore(ctx, "postgres", dsn)
	if store != nil {
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		t.Error("Workspace opened an unsupported PostgreSQL database")
	}
	if err == nil || !strings.Contains(err.Error(), "PostgreSQL database encoding is LATIN1") ||
		!strings.Contains(err.Error(), "configure a database with UTF8 encoding") {
		t.Errorf("opening Workspace on LATIN1: got %v, want an actionable database encoding error", err)
	}
	var tables int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pg_catalog.pg_tables
		WHERE schemaname IN ('workspace_test', 'public')`).Scan(&tables); err != nil {
		t.Fatal(err)
	}
	if tables != 0 {
		t.Errorf("Workspace startup created %d tables before rejecting LATIN1", tables)
	}
	t.Logf("Workspace OpenServerStore on %s (client %s, schema %s): %v; migration tables: %d",
		serverEncoding, clientEncoding, schema, err, tables)
}

func TestPostgresUsesUTF8OnEveryConnection(t *testing.T) {
	dsn := createDatabase(t, "postgres", " WITH TEMPLATE template0 ENCODING 'UTF8' LOCALE 'C'")
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	query := u.Query()
	query.Set("client_encoding", "EUC_JP")
	u.RawQuery = query.Encode()
	dsn = u.String()

	raw, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := raw.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx := t.Context()
	var serverEncoding, clientEncoding string
	if err := raw.QueryRowContext(ctx, `SELECT current_setting('server_encoding'),
		current_setting('client_encoding')`).Scan(&serverEncoding, &clientEncoding); err != nil {
		t.Fatal(err)
	}
	if serverEncoding != "UTF8" || clientEncoding != "EUC_JP" {
		t.Fatalf("fixture server encoding=%q, unmodified client encoding=%q", serverEncoding, clientEncoding)
	}

	pool, err := serverdb.Open(ctx, "postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})
	// Keep both connections checked out so the second must be newly opened.
	const operationID = "provision-café-名-🧪"
	for range 2 {
		conn, err := pool.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
		var got string
		if err := conn.QueryRowContext(ctx, "SELECT current_setting('client_encoding'), $1::text",
			operationID).Scan(&clientEncoding, &got); err != nil {
			t.Fatal(err)
		}
		if clientEncoding != "UTF8" || got != operationID {
			t.Fatalf("pooled client encoding=%q, operation ID round trip=%q (want %q)", clientEncoding, got, operationID)
		}
	}
	t.Logf("UTF8 database with client_encoding=EUC_JP: serverdb.Open used UTF8 on two checked-out connections and round-tripped %q", operationID)
}
