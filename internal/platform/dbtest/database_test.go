package dbtest_test

import (
	"testing"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

func TestIsolatedDatabase(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			for range 2 {
				db, err := serverdb.Open(t.Context(), driver, dbtest.DSN(t, driver))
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
