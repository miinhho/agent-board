package storage

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"modernc.org/sqlite"
)

func TestManagedCreatePolicySQLiteRefusesIncompatible(t *testing.T) {
	for _, layout := range []string{"static", "unfinished", "foreign_object", "missing_constraint", "unknown_version"} {
		t.Run(layout, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "workspace.db")
			if layout == "static" {
				store, err := OpenSQLite(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.SetProvider(ctx, "opensandbox"); err != nil {
					t.Fatal(err)
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				store, err := OpenSQLiteWithCreatePolicy(ctx, path)
				if err != nil {
					t.Fatal(err)
				}
				stmt := map[string]string{
					"unfinished":         `DELETE FROM workspace_create_policy_format`,
					"foreign_object":     `CREATE TABLE foreign_payload (value TEXT)`,
					"missing_constraint": `DROP TABLE workspace_create_inputs; CREATE TABLE workspace_create_inputs (workspace_id TEXT, effective_ttl INTEGER, policy_revision INTEGER)`,
					"unknown_version":    `UPDATE workspace_create_policy_format SET version = 2`,
				}[layout]
				if _, err := store.db.ExecContext(ctx, stmt); err != nil {
					t.Fatal(err)
				}
				if err := store.Close(); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if store, err := OpenSQLiteWithCreatePolicy(ctx, path); !errors.Is(err, schemainit.ErrIncompatible) {
				if store != nil {
					_ = store.Close()
				}
				t.Fatalf("expected incompatible schema, got %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("refusal changed the database: %v", err)
			}
		})
	}
}

func TestManagedCreatePolicyRefusesIncompatibleWAL(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "workspace.db")
	writer, err := OpenSQLiteWithCreatePolicy(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close() }()
	if _, err := writer.db.ExecContext(ctx, `UPDATE workspace_create_policy_format SET version = 2`); err != nil {
		t.Fatal(err)
	}
	if store, err := OpenSQLiteWithCreatePolicy(ctx, path); !errors.Is(err, schemainit.ErrIncompatible) {
		if store != nil {
			_ = store.Close()
		}
		t.Fatalf("opened a managed database whose live format changed: %v", err)
	}
	if version, err := writer.sqlite.ReadPolicyFormat(ctx); err != nil || version != 2 {
		t.Fatalf("refusal changed the live version: %d, %v", version, err)
	}
}

// openSQLitePolicyAtGate pauses the real driver's transaction entry or
// commit without adding test hooks to the store. The managed schema must exist.
func openSQLitePolicyAtGate(t *testing.T, path string, beforeBegin, beforeCommit func()) *PolicySQLiteStore {
	t.Helper()
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw&_txlock=immediate&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"}
	pool := sql.OpenDB(policyGateConnector{backend: &sqlite.Driver{}, dsn: uri.String(), beforeBegin: beforeBegin, beforeCommit: beforeCommit})
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Error(err)
		}
	})
	return managedSQLiteStore(newSQLiteStore(pool))
}

type policyGateConnector struct {
	backend                   driver.Driver
	dsn                       string
	beforeBegin, beforeCommit func()
}

func (c policyGateConnector) Driver() driver.Driver { return c.backend }

func (c policyGateConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.backend.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return policyGateConn{Conn: conn, beforeBegin: c.beforeBegin, beforeCommit: c.beforeCommit}, nil
}

type policyGateConn struct {
	driver.Conn
	beforeBegin, beforeCommit func()
}

func (c policyGateConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.beforeBegin != nil {
		c.beforeBegin()
	}
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return policyGateTx{Tx: tx, beforeCommit: c.beforeCommit}, nil
}

type policyGateTx struct {
	driver.Tx
	beforeCommit func()
}

func (tx policyGateTx) Commit() error {
	if tx.beforeCommit != nil {
		tx.beforeCommit()
	}
	return tx.Tx.Commit()
}
