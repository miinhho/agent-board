package workspace

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"modernc.org/sqlite"
)

// OpenSQLitePolicyAtGateForTest pauses the real driver's transaction entry or
// commit without adding test hooks to the store. The managed schema must exist.
func OpenSQLitePolicyAtGateForTest(t *testing.T, path string, beforeBegin, beforeCommit func()) *PolicySQLiteStore {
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
	return &PolicySQLiteStore{SQLiteStore: &SQLiteStore{db: pool}}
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
