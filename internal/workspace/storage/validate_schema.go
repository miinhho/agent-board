package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/sqlitegen"
)

var errMySQLCreatePolicyEngine = fmt.Errorf("workspace creation policy requires InnoDB tables: %w", schemainit.ErrIncompatible)

const serverCreatePolicyFormatVersion = 1

func verifyCreatePolicyVersion(version int64, err error) error {
	if errors.Is(err, sql.ErrNoRows) || err == nil && version != serverCreatePolicyFormatVersion {
		return errInstalledWorkspaceFormat
	}
	return err
}

func verifyMySQLCreatePolicyEngines(ctx context.Context, conn schemainit.Conn) error {
	var count int
	if err := conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
		WHERE table_schema = DATABASE() AND engine = 'InnoDB'
		AND table_name IN ('workspace_schema_namespace_v1', 'workspaces', 'workspace_provider', 'workspace_attempt_commands',
			'workspace_create_policy_format', 'workspace_create_policies', 'workspace_create_policy_receipts', 'workspace_create_inputs')`).Scan(&count); err != nil {
		return err
	}
	if count != 8 {
		return errMySQLCreatePolicyEngine
	}
	return nil
}

func verifyMySQLCreatePolicy(ctx context.Context, conn schemainit.Conn) error {
	if err := verifyMySQLCreatePolicyEngines(ctx, conn); err != nil {
		return err
	}
	if err := verifyServerCreatePolicyColumns(ctx, conn); err != nil {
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
		return errInstalledWorkspaceFormat
	}
	return nil
}

func verifyServerCreatePolicyColumns(ctx context.Context, conn schemainit.Conn) error {
	rows, err := conn.QueryContext(ctx, `SELECT p.namespace, p.revision, p.policy, r.request_key, r.namespace, r.operator_id,
		r.request_id, r.expected_revision, r.committed_revision, r.policy, i.workspace_id, i.effective_ttl, i.policy_revision,
		w.id, w.operation_key, w.namespace, w.owner_id, w.operation_id, w.requested_image, w.requested_ttl,
		w.image, w.provider_id, w.expires_at, w.deleted, a.workspace_id, a.attempt_key, a.handle, a.stopping, a.exited, b.slot, b.name
		FROM workspace_create_policies p CROSS JOIN workspace_create_policy_receipts r CROSS JOIN workspace_create_inputs i
		CROSS JOIN workspaces w CROSS JOIN workspace_attempt_commands a CROSS JOIN workspace_provider b WHERE FALSE`)
	if err != nil {
		return err
	}
	return rows.Close()
}

func (s *ServerStore) initInstalledSchema(ctx context.Context, driver string, initialize func(schemainit.Conn) error) error {
	var reopening bool
	return schemainit.InitInstalledServer(ctx, s.db, driver, "workspace", "workspace", workspaceServerSchemaLock,
		func(conn schemainit.Conn, marked bool) error {
			reopening = marked
			return verifyInstalledWorkspaceSchema(ctx, conn, driver, marked)
		}, func(conn schemainit.Conn) error {
			// MySQL normally replays baseline DDL for a marked database, but
			// installed admission only accepts an already complete layout.
			if reopening {
				return nil
			}
			return initialize(conn)
		})
}

var errInstalledWorkspaceFormat = fmt.Errorf("installed Workspace requires a completed managed policy format or a pristine database: %w", schemainit.ErrIncompatible)

func verifyInstalledWorkspaceSchema(ctx context.Context, conn schemainit.Conn, driver string, marked bool) error {
	const tables = `('workspace_schema_namespace_v1', 'workspaces', 'workspace_attempt_commands', 'workspace_provider',
		'workspace_create_policy_format', 'workspace_create_policies', 'workspace_create_policy_receipts', 'workspace_create_inputs')`
	// A policy marker is only meaningful alongside the complete set of base
	// tables. Include other relation kinds when checking for pristine storage.
	query := `SELECT COUNT(*), COUNT(CASE WHEN table_type = 'BASE TABLE' AND CAST(table_name AS BINARY) IN ` + tables + `
		THEN 1 END) FROM information_schema.tables WHERE table_schema = DATABASE()
		AND (@@lower_case_table_names != 0 OR CAST(table_schema AS BINARY) = CAST(DATABASE() AS BINARY))`
	if driver == "postgres" {
		query = `SELECT COUNT(*), COUNT(CASE WHEN c.relkind = 'r' AND c.relname IN ` + tables + `
			THEN 1 END) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
			WHERE n.nspname = pg_catalog.current_schema() AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')`
	}
	var total, known int
	if err := conn.QueryRowContext(ctx, query).Scan(&total, &known); err != nil {
		return err
	}
	if !marked && total == 0 {
		return nil
	}
	if !marked || total != 8 || known != 8 {
		return errInstalledWorkspaceFormat
	}
	q := serverQueries(driver, conn)
	if q.mysql != nil {
		version, err := q.mysql.ReadPolicyFormat(ctx)
		if err := verifyCreatePolicyVersion(int64(version), err); err != nil {
			return err
		}
		return verifyMySQLCreatePolicy(ctx, conn)
	}
	version, err := q.postgres.ReadPolicyFormat(ctx)
	if err := verifyCreatePolicyVersion(int64(version), err); err != nil {
		return err
	}
	return verifyServerCreatePolicyColumns(ctx, conn)
}

func sqlitePolicyVersion(ctx context.Context, conn schemainit.Conn) error {
	return verifyCreatePolicyVersion(sqlitegen.New(conn).ReadPolicyFormat(ctx))
}
