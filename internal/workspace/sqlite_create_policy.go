package workspace

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

const createPolicySchema = `CREATE TABLE workspace_create_policies (
	namespace TEXT PRIMARY KEY NOT NULL,
	revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
	policy BLOB,
	CHECK ((revision = 0 AND policy IS NULL) OR (revision > 0 AND policy IS NOT NULL))
);
CREATE TABLE workspace_create_policy_receipts (
	namespace TEXT NOT NULL,
	operator_id TEXT NOT NULL,
	request_id TEXT NOT NULL,
	expected_revision INTEGER NOT NULL,
	committed_revision INTEGER NOT NULL,
	policy BLOB NOT NULL,
	PRIMARY KEY (namespace, operator_id, request_id)
);
CREATE TABLE workspace_create_inputs (
	workspace_id TEXT PRIMARY KEY NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
	effective_ttl INTEGER NOT NULL,
	policy_revision INTEGER NOT NULL
);
CREATE TABLE workspace_create_policy_format (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	version INTEGER NOT NULL
);
INSERT INTO workspace_create_policy_format VALUES (1, 1);`

var sqlitePolicyQueries = policySQL{
	gate:            `INSERT INTO workspace_create_policies (namespace) VALUES (?) ON CONFLICT (namespace) DO NOTHING`,
	read:            readCreatePolicySQL,
	revision:        readPolicyRevisionSQL,
	update:          updateCreatePolicySQL,
	readReceipt:     readCreateReceiptSQL,
	writeReceipt:    writeCreateReceiptSQL + `) VALUES (?, ?, ?, ?, ?, ?)`,
	findOperation:   findSQLiteWorkspaceOperation,
	insertOperation: insertSQLiteWorkspace,
	pinInputs:       reserveCreateInputsSQL,
}

type PolicySQLiteStore struct {
	*SQLiteStore
	policySQLStore
}

func managedSQLiteStore(store *SQLiteStore) *PolicySQLiteStore {
	return &PolicySQLiteStore{SQLiteStore: store, policySQLStore: policySQLStore{pool: store.db, queries: &sqlitePolicyQueries}}
}

// OpenSQLiteWithCreatePolicy upgrades a compatible store before making it
// available. Stop legacy writers first; the old create path ignores this policy.
func OpenSQLiteWithCreatePolicy(ctx context.Context, path string) (*PolicySQLiteStore, error) {
	store, err := OpenSQLite(ctx, path)
	if err != nil {
		return nil, err
	}
	if err := upgradeSQLiteCreatePolicy(ctx, store.db); err != nil {
		return nil, errors.Join(fmt.Errorf("upgrade Workspace creation policy: %w", err), store.Close())
	}
	return managedSQLiteStore(store), nil
}

func upgradeSQLiteCreatePolicy(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema
		WHERE type = 'table' AND name = 'workspace_create_policy_format')`).Scan(&exists); err != nil {
		return err
	}
	if exists != 0 {
		var version int
		if err := tx.QueryRowContext(ctx, `SELECT version FROM workspace_create_policy_format WHERE id = 1`).Scan(&version); err != nil {
			return err
		}
		if version != 1 {
			return errors.New("unsupported Workspace creation policy format")
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx, createPolicySchema); err != nil {
		return err
	}
	return tx.Commit()
}
