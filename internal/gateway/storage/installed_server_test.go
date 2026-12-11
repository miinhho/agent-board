package storage

import (
	"errors"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

func TestInstalledGatewaySchemaAdmission(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			dsn := dbtest.DSN(t, driver)
			open := func(installed bool) (*ServerStore, error) {
				db, err := serverdb.Open(ctx, driver, dsn)
				if err != nil {
					return nil, err
				}
				return openServerStore(ctx, db, driver, installed)
			}
			db, err := serverdb.Open(ctx, driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			})
			if _, err := db.ExecContext(ctx, `CREATE TABLE other_role_state (id INTEGER NOT NULL)`); err != nil {
				t.Fatal(err)
			}
			s, err := open(true)
			if s != nil {
				_ = s.Close()
			}
			if !errors.Is(err, schemainit.ErrIncompatible) {
				t.Fatalf("installed opener admitted unrelated schema: %v", err)
			}
			var objects int
			catalog := `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()`
			if driver == "postgres" {
				catalog = `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema()`
			}
			if err := db.QueryRowContext(ctx, catalog).Scan(&objects); err != nil || objects != 1 {
				t.Fatalf("refusal changed schema: count=%d, err=%v", objects, err)
			}
			if _, err := db.ExecContext(ctx, `DROP TABLE other_role_state`); err != nil {
				t.Fatal(err)
			}
			s, err = open(true)
			if err != nil {
				t.Fatal(err)
			}
			err = s.PutUpstream(ctx, "red", gateway.Upstream{ID: "peer", Protocol: gateway.MCP, Endpoint: "https://example.test"})
			if err := errors.Join(err, s.Close()); err != nil {
				t.Fatal(err)
			}
			for _, installed := range []bool{false, true} {
				s, err := open(installed)
				if err != nil {
					t.Fatal(err)
				}
				upstreams, err := s.ListUpstreams(ctx, "red")
				if err := errors.Join(err, s.Close()); err != nil {
					t.Fatal(err)
				}
				if len(upstreams) != 1 || upstreams[0].ID != "peer" {
					t.Fatalf("reopen (installed=%t) lost Gateway data: %v", installed, upstreams)
				}
			}
		})
	}
}
