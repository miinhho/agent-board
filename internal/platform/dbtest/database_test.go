package dbtest

import (
	"database/sql"
	"net/url"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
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

	store, err := workspace.OpenServerStore(ctx, "postgres", dsn)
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
