// Package dbtest provisions isolated databases for storage integration tests.
package dbtest

import (
	"context"
	"crypto/rand"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

// DSN creates a database dedicated to t and drops it on cleanup. Close all
// stores opened on the returned DSN before cleanup. Fixture credentials need
// CREATE/DROP DATABASE; the application does not.
func DSN(t testing.TB, driver string) string {
	t.Helper()
	return createDatabase(t, driver, "")
}

func createDatabase(t testing.TB, driver, options string) string {
	t.Helper()
	var key string
	switch driver {
	case "mysql":
		key = "AGENT_BOARD_TEST_MYSQL_DSN"
	case "postgres":
		key = "AGENT_BOARD_TEST_POSTGRES_DSN"
	default:
		t.Fatalf("unknown test database driver %q", driver)
	}
	base := os.Getenv(key)
	if base == "" {
		t.Skipf("set %s to run %s integration tests", key, driver)
	}
	name := "ab_" + strings.ToLower(rand.Text())
	var dsn string
	if driver == "mysql" {
		cfg, err := mysql.ParseDSN(base)
		if err != nil {
			t.Fatal("invalid MySQL fixture DSN")
		}
		cfg.DBName = name
		dsn = cfg.FormatDSN()
	} else {
		u, err := url.Parse(base)
		if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
			t.Fatal("PostgreSQL fixture DSN must be a URL")
		}
		u.Path, u.RawPath = "/"+name, ""
		// Both pgx database aliases in a URL query override its path.
		query := u.Query()
		query.Del("database")
		query.Del("dbname")
		u.RawQuery = query.Encode()
		dsn = u.String()
	}
	admin, err := serverdb.Open(t.Context(), driver, base)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := admin.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := admin.ExecContext(t.Context(), "CREATE DATABASE "+name+options); err != nil {
		t.Fatalf("create %s fixture: %v", driver, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP DATABASE "+name); err != nil {
			t.Errorf("drop %s fixture: %v", driver, err)
		}
	})
	return dsn
}
