package workspace

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

type PolicyServerStore struct {
	*ServerStore
	policySQLStore
}

// OpenServerStoreWithCreatePolicy upgrades a compatible server store before
// returning it. Legacy writers must be stopped before enabling managed policy.
func OpenServerStoreWithCreatePolicy(ctx context.Context, driver, dsn string) (*PolicyServerStore, error) {
	store, err := openServerStore(ctx, driver, dsn, true)
	if err != nil {
		return nil, err
	}
	if store.dialect == postgres {
		// InitServer skips the callback when the baseline already exists.
		// Use its same lock and isolation for the additive upgrade.
		err = store.transaction(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, workspaceServerSchemaLock); err != nil {
				return err
			}
			return upgradeServerCreatePolicy(ctx, tx, postgres)
		})
		if err != nil {
			return nil, errors.Join(fmt.Errorf("upgrade Workspace creation policy: %w", err), store.Close())
		}
	}
	return &PolicyServerStore{ServerStore: store, policySQLStore: policySQLStore{
		pool: store.db, queries: &serverPolicyQueries[store.dialect], server: true,
	}}, nil
}

var serverPolicyQueries = newServerPolicyQueries()

func newServerPolicyQueries() (out [2]policySQL) {
	gate := serverInsert(`INSERT INTO workspace_create_policies (namespace) VALUES (?)`,
		` ON DUPLICATE KEY UPDATE namespace = workspace_create_policies.namespace`,
		` ON CONFLICT (namespace) DO NOTHING`)
	lock := serverSQL(`SELECT 1 FROM workspace_create_policies WHERE namespace = ? FOR UPDATE`)
	read, revision, update := serverSQL(readCreatePolicySQL), serverSQL(readPolicyRevisionSQL), serverSQL(updateCreatePolicySQL)
	readReceipt := serverSQL(readCreateReceiptSQL + ` AND request_key = ?`)
	writeReceipt := serverSQL(writeCreateReceiptSQL + `, request_key) VALUES (?, ?, ?, ?, ?, ?, ?)`)
	insert, pin := serverSQL(insertServerWorkspace), serverSQL(reserveCreateInputsSQL)
	for i := range out {
		out[i] = policySQL{
			gate: gate[i], lock: lock[i], read: read[i], revision: revision[i], update: update[i],
			readReceipt: readReceipt[i], writeReceipt: writeReceipt[i], findOperation: findOperationSQL[i],
			insertOperation: insert[i], pinInputs: pin[i],
		}
	}
	return out
}

func serverCreatePolicyDDL(dialect int) [4]string {
	namespace, key, id, blob, engine := "VARBINARY(63)", "BINARY(32)", "VARBINARY(255)", "LONGBLOB", " ENGINE=InnoDB"
	create := "CREATE TABLE IF NOT EXISTS "
	if dialect == postgres {
		namespace, key, id, blob, engine = "BYTEA", "BYTEA", "BYTEA", "BYTEA", ""
		// PostgreSQL cannot leave a partial upgrade from this transaction.
		// Refuse to adopt an unversioned table instead of guessing its format.
		create = "CREATE TABLE "
	}
	return [4]string{
		`CREATE TABLE IF NOT EXISTS workspace_create_policy_format (
			id SMALLINT PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL)` + engine,
		fmt.Sprintf(create+`workspace_create_policies (
			namespace %s PRIMARY KEY, revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0), policy %s,
			CHECK ((revision = 0 AND policy IS NULL) OR (revision > 0 AND policy IS NOT NULL)))%s`, namespace, blob, engine),
		fmt.Sprintf(create+`workspace_create_policy_receipts (
			request_key %[1]s PRIMARY KEY, namespace %[2]s NOT NULL, operator_id %[3]s NOT NULL, request_id %[3]s NOT NULL,
			expected_revision BIGINT NOT NULL, committed_revision BIGINT NOT NULL, policy %[3]s NOT NULL)%[4]s`, key, namespace, blob, engine),
		fmt.Sprintf(create+`workspace_create_inputs (
			workspace_id %s PRIMARY KEY, effective_ttl BIGINT NOT NULL, policy_revision BIGINT NOT NULL,
			FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE)%s`, id, engine),
	}
}

var errMySQLCreatePolicyEngine = errors.New("Workspace creation policy requires InnoDB tables")

func upgradeServerCreatePolicy(ctx context.Context, conn schemainit.Conn, dialect int) error {
	ddl := serverCreatePolicyDDL(dialect)
	if _, err := conn.ExecContext(ctx, ddl[0]); err != nil {
		return err
	}
	var version int
	if err := conn.QueryRowContext(ctx, `SELECT version FROM workspace_create_policy_format WHERE id = 1`).Scan(&version); !errors.Is(err, sql.ErrNoRows) {
		if err != nil {
			return err
		}
		if version != 1 {
			return errors.New("unsupported Workspace creation policy format")
		}
		if dialect == mySQL {
			return verifyMySQLCreatePolicyEngines(ctx, conn)
		}
		return nil
	}
	for _, stmt := range ddl[1:] {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	const published = `INSERT INTO workspace_create_policy_format (id, version) VALUES (1, 1)`
	if dialect == postgres {
		_, err := conn.ExecContext(ctx, published)
		return err
	}
	// MySQL's DDL commits independently. An empty format table is not a
	// completion marker; verify the resumed layout and commit the marker last
	// on the same connection that holds the Workspace initialization lock.
	if err := verifyMySQLCreatePolicy(ctx, conn); err != nil {
		return err
	}
	session, ok := conn.(*sql.Conn)
	if !ok {
		return errors.New("Workspace MySQL policy upgrade requires a pinned schema connection")
	}
	tx, err := session.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, published); err != nil {
		return err
	}
	return tx.Commit()
}

func verifyMySQLCreatePolicyEngines(ctx context.Context, conn schemainit.Conn) error {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
		WHERE table_schema = DATABASE() AND engine = 'InnoDB'
		AND table_name IN ('workspaces', 'workspace_create_policy_format', 'workspace_create_policies',
			'workspace_create_policy_receipts', 'workspace_create_inputs')`).Scan(&count); err != nil {
		return err
	}
	if count != 5 {
		return errMySQLCreatePolicyEngine
	}
	return nil
}

func verifyMySQLCreatePolicy(ctx context.Context, conn schemainit.Conn) error {
	if err := verifyMySQLCreatePolicyEngines(ctx, conn); err != nil {
		return err
	}
	// Validate the columns the managed paths use, including for a table that
	// was already present when CREATE TABLE IF NOT EXISTS was replayed.
	rows, err := conn.QueryContext(ctx, `SELECT p.namespace, p.revision, p.policy, r.request_key, r.namespace, r.operator_id,
		r.request_id, r.expected_revision, r.committed_revision, r.policy, i.workspace_id, i.effective_ttl, i.policy_revision
		FROM workspace_create_policies p CROSS JOIN workspace_create_policy_receipts r CROSS JOIN workspace_create_inputs i WHERE FALSE`)
	if err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	var total, expected int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(CASE WHEN
		(table_name = 'workspace_create_policy_format' AND column_name = 'id') OR
		(table_name = 'workspace_create_policies' AND column_name = 'namespace') OR
		(table_name = 'workspace_create_policy_receipts' AND column_name = 'request_key') OR
		(table_name = 'workspace_create_inputs' AND column_name = 'workspace_id') THEN 1 END)
		FROM information_schema.KEY_COLUMN_USAGE WHERE table_schema = DATABASE() AND constraint_name = 'PRIMARY'
		AND table_name IN ('workspace_create_policy_format', 'workspace_create_policies', 'workspace_create_policy_receipts', 'workspace_create_inputs')`).Scan(&total, &expected); err != nil {
		return err
	}
	var cascade int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.REFERENTIAL_CONSTRAINTS
		WHERE constraint_schema = DATABASE() AND table_name = 'workspace_create_inputs'
		AND referenced_table_name = 'workspaces' AND delete_rule = 'CASCADE'`).Scan(&cascade); err != nil {
		return err
	}
	if total != 4 || expected != 4 || cascade != 1 {
		return errors.New("incomplete Workspace creation policy schema")
	}
	return nil
}
