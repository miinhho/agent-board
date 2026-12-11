package storage

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
)

func TestInstalledServerPolicySchema(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			for _, layout := range []string{"legacy", "unfinished_policy", "foreign_layout", "known_policy", "pristine"} {
				t.Run(layout, func(t *testing.T) {
					dsn := dbtest.DSN(t, driver)
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					pool := openWorkspaceFixture(t, ctx, driver, dsn)
					defer func() { _ = pool.Close() }()
					openInstalled := func() (*PolicyServerStore, error) {
						return initializeInstalledServer(ctx, driver, openWorkspaceFixture(t, ctx, driver, dsn))
					}
					var managed *PolicyServerStore
					var err error
					switch layout {
					case "legacy":
						// An old writer remains connected while installed admission runs.
						legacy, err := OpenServerStore(ctx, driver, dsn)
						if err != nil {
							t.Fatal(err)
						}
						defer func() { _ = legacy.Close() }()
					case "unfinished_policy", "known_policy":
						managed, err = OpenServerStoreWithCreatePolicy(ctx, driver, dsn)
					case "foreign_layout":
						_, err = pool.ExecContext(ctx, `CREATE TABLE foreign_payload (value INTEGER)`)
					case "pristine":
						managed, err = openInstalled()
					}
					if err != nil {
						t.Fatal(err)
					}
					if managed != nil {
						defer func() { _ = managed.Close() }()
					}
					if layout == "unfinished_policy" {
						if _, err := pool.ExecContext(ctx, `DELETE FROM workspace_create_policy_format WHERE id = 1`); err != nil {
							t.Fatal(err)
						}
					}
					if layout != "known_policy" && layout != "pristine" {
						before := workspaceFixtureTables(t, ctx, pool, driver)
						got, err := openInstalled()
						if got != nil {
							_ = got.Close()
						}
						if !errors.Is(err, schemainit.ErrIncompatible) {
							t.Fatalf("installed admission did not refuse %s: %v", layout, err)
						}
						if after := workspaceFixtureTables(t, ctx, pool, driver); !slices.Equal(before, after) {
							t.Fatalf("refusal modified the schema: before %v, after %v", before, after)
						}
						if layout == "unfinished_policy" {
							if version, err := readServerPolicyVersion(ctx, pool, driver); !errors.Is(err, sql.ErrNoRows) {
								t.Fatalf("refusal changed the completion marker: %d, %v", version, err)
							}
						}
						return
					}
					actor := identity.Actor{Namespace: "west", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
					const image = "test:image"
					cfg := workspace.Config{DefaultImage: image, AllowedImages: []string{image}, DefaultTTL: time.Minute, MaxTTL: time.Minute}
					if receipt, err := managed.WriteCreatePolicy(ctx, actor, "enroll", 0, cfg, workspace.Config.Validate); err != nil || receipt.Policy.Revision != 1 {
						t.Fatalf("could not persist policy and receipt before restart: %+v, %v", receipt, err)
					}
					if err := managed.Close(); err != nil {
						t.Fatal(err)
					}
					restarted, err := openInstalled()
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = restarted.Close() }()
					if got, err := restarted.ReadCreatePolicy(ctx, actor.Namespace); err != nil || got.Revision != 1 || got.DefaultImage != image {
						t.Fatalf("restart did not preserve policy: %+v, %v", got, err)
					}
					if receipt, err := restarted.WriteCreatePolicy(ctx, actor, "enroll", 0, cfg, workspace.Config.Validate); err != nil || receipt.Policy.Revision != 1 {
						t.Fatalf("restart did not preserve the exact receipt: %+v, %v", receipt, err)
					}
				})
			}
		})
	}
}

func TestInstalledServerWaitsForLegacySchema(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			dsn := dbtest.DSN(t, driver)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			legacy := openWorkspaceFixture(t, ctx, driver, dsn)
			defer func() { _ = legacy.Close() }()
			installed := openWorkspaceFixture(t, ctx, driver, dsn)
			defer func() { _ = installed.Close() }()

			pidSQL := `SELECT pg_backend_pid()`
			waitingSQL := `SELECT EXISTS(SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)))`
			if driver == "mysql" {
				pidSQL = `SELECT CONNECTION_ID()`
				waitingSQL = `SELECT EXISTS(SELECT 1 FROM performance_schema.metadata_locks p
					JOIN performance_schema.metadata_locks b USING (OBJECT_TYPE, OBJECT_NAME)
					JOIN performance_schema.threads t ON t.THREAD_ID = b.OWNER_THREAD_ID
					WHERE p.OBJECT_TYPE = 'USER LEVEL LOCK' AND p.LOCK_STATUS = 'PENDING'
					AND b.LOCK_STATUS = 'GRANTED' AND t.PROCESSLIST_ID = ?)`
			}
			done := make(chan error, 1)
			err := schemainit.InitServer(ctx, legacy, driver, "workspace", workspaceServerSchemaLock, func(conn schemainit.Conn) error {
				var blocker int64
				if err := conn.QueryRowContext(ctx, pidSQL).Scan(&blocker); err != nil {
					return err
				}
				go func() {
					store, err := initializeInstalledServer(ctx, driver, installed)
					if store != nil {
						_ = store.Close()
					}
					done <- err
				}()
				tick := time.NewTicker(time.Millisecond)
				defer tick.Stop()
				for {
					var waiting bool
					if err := legacy.QueryRowContext(ctx, waitingSQL, blocker).Scan(&waiting); err != nil {
						return err
					}
					if waiting {
						// Publish a legacy-only layout while its schema lock is held.
						_, err := conn.ExecContext(ctx, `CREATE TABLE workspaces (legacy_value INTEGER)`)
						return err
					}
					select {
					case err := <-done:
						t.Fatalf("installed admission completed before the legacy lock released: %v", err)
					case <-ctx.Done():
						return ctx.Err()
					case <-tick.C:
					}
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if !errors.Is(err, schemainit.ErrIncompatible) {
					t.Fatalf("installed admission did not refuse the winning legacy layout: %v", err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if after := workspaceFixtureTables(t, ctx, legacy, driver); !slices.Equal(after, []string{"workspace_schema_namespace_v1", "workspaces"}) {
				t.Fatalf("installed admission changed the winning legacy layout: %v", after)
			}
		})
	}
}

func openWorkspaceFixture(t *testing.T, ctx context.Context, driver, dsn string) *sql.DB {
	t.Helper()
	pool, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	return pool
}

func readServerPolicyVersion(ctx context.Context, db *sql.DB, driver string) (int32, error) {
	q := serverQueries(driver, db)
	if q.mysql != nil {
		return q.mysql.ReadPolicyFormat(ctx)
	}
	return q.postgres.ReadPolicyFormat(ctx)
}

func workspaceFixtureTables(t *testing.T, ctx context.Context, pool *sql.DB, driver string) []string {
	t.Helper()
	query := `SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()`
	if driver == "mysql" {
		query = `SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()`
	}
	rows, err := pool.QueryContext(ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	return names
}
