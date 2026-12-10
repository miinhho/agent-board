package execution

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

//go:embed schema/server_workload_assignment.sql
var serverAssignmentSchemaTemplate string

var postgresAssignmentSchema = renderAssignmentSchema("BYTEA", "BYTEA", "BYTEA", "BYTEA", "", "sha256(%s)")
var mysqlAssignmentSchema = renderAssignmentSchema("VARBINARY(63)", "LONGBLOB", "BINARY(32)", "VARBINARY(64)", " ENGINE=InnoDB", "UNHEX(SHA2(%s, 256))")

func renderAssignmentSchema(scopeType, identityType, digestType, taskType, engine, digest string) string {
	return strings.NewReplacer(
		"{{scope}}", scopeType, "{{identity}}", identityType, "{{digest}}", digestType, "{{task_id}}", taskType,
		"{{engine}}", engine, "{{owner_digest}}", fmt.Sprintf(digest, "owner_id"),
		"{{workload_digest}}", fmt.Sprintf(digest, "workload_id"), "{{operator_digest}}", fmt.Sprintf(digest, "operator_id"),
		"{{request_digest}}", fmt.Sprintf(digest, "request_id"),
	).Replace(serverAssignmentSchemaTemplate)
}

// OpenServerWithWorkloadAssignments opts into managed assignments after the old
// writers have stopped. A completed cutover never consults the legacy mapping again.
func OpenServerWithWorkloadAssignments(ctx context.Context, driver, dsn string, cutover WorkloadAssignmentCutover) (*WorkloadAssignmentStore, error) {
	base, err := openServerStore(ctx, driver, dsn, nil)
	if err != nil {
		return nil, err
	}
	if err := upgradeServerWorkloadAssignments(ctx, base, cutover); err != nil {
		return nil, errors.Join(fmt.Errorf("upgrade Execution workload assignments: %w", err), base.Close())
	}
	return &WorkloadAssignmentStore{store: base}, nil
}

func serverAssignmentCurrent(ctx context.Context, q queries) (bool, error) {
	schema := `current_schema()`
	if q.driver == "mysql" {
		schema = `DATABASE()`
	}
	return assignmentFormatCurrent(ctx, q, `SELECT EXISTS(SELECT 1 FROM information_schema.tables
		WHERE table_schema = `+schema+` AND table_type = 'BASE TABLE' AND table_name = 'execution_workload_assignment_format')`)
}

func upgradeServerWorkloadAssignments(ctx context.Context, store *sqlStore, cutover WorkloadAssignmentCutover) error {
	current, err := serverAssignmentCurrent(ctx, store.queries)
	if err != nil {
		return err
	}
	if current {
		if store.driver == "mysql" {
			return verifyMySQLAssignmentStorage(ctx, store.queries)
		}
		return nil
	}
	plan, err := prepareAssignmentCutover(ctx, store.queries, cutover)
	if err != nil {
		return err
	}
	if store.driver == "mysql" {
		return upgradeMySQLWorkloadAssignments(ctx, store, plan)
	}
	return store.write(ctx, func(q queries) error {
		if _, err := q.ExecContext(ctx, postgresInitLock); err != nil {
			return err
		}
		if current, err := serverAssignmentCurrent(ctx, q); current || err != nil {
			return err
		}
		// Fence Task inserts and edits before comparing the externally verified snapshot.
		if _, err := q.ExecContext(ctx, `LOCK TABLE execution_tasks IN SHARE MODE`); err != nil {
			return err
		}
		if err := plan.checkTasks(ctx, q, unlockedAssignmentTasks); err != nil {
			return err
		}
		if err := ensureTaskDiscoveryIndex(ctx, q); err != nil {
			return err
		}
		// PostgreSQL cannot leave partial DDL here; an existing table without a stamp is not ours to repair.
		if err := execServerSchema(ctx, q, strings.ReplaceAll(postgresAssignmentSchema, "IF NOT EXISTS ", "")); err != nil {
			return err
		}
		return plan.commit(ctx, q)
	})
}

func upgradeMySQLWorkloadAssignments(ctx context.Context, store *sqlStore, plan assignmentCutoverPlan) error {
	return schemainit.InitServer(ctx, store.db, "mysql", "execution", postgresInitLock, func(conn schemainit.Conn) error {
		q := queries{conn: conn, driver: "mysql"}
		current, err := serverAssignmentCurrent(ctx, q)
		if err != nil {
			return err
		}
		if current {
			return verifyMySQLAssignmentStorage(ctx, q)
		}
		if err := plan.checkTasks(ctx, q, unlockedAssignmentTasks); err != nil {
			return err
		}
		if err := requireMySQLAssignmentTable(ctx, q, "execution_tasks", ""); err != nil {
			return err
		}
		if err := execServerSchema(ctx, q, mysqlAssignmentSchema); err != nil {
			return err
		}
		if err := verifyMySQLAssignmentStorage(ctx, q); err != nil {
			return err
		}
		if err := ensureTaskDiscoveryIndex(ctx, q); err != nil {
			return err
		}
		// MySQL commits DDL separately. Start the backfill on the connection
		// holding the init lock, and lock the full primary-key range (including
		// gaps) at REPEATABLE READ so the recheck cannot miss a late signal Task.
		tx, err := conn.(*sql.Conn).BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		q.conn = tx
		if err := plan.checkTasks(ctx, q, assignmentTasks+` FORCE INDEX (PRIMARY) ORDER BY id FOR UPDATE`); err != nil {
			return err
		}
		if err := plan.commit(ctx, q); err != nil {
			return err
		}
		return tx.Commit()
	})
}

const assignmentMySQLCatalogScope = `table_schema = DATABASE()
	AND (@@lower_case_table_names != 0 OR CAST(table_schema AS BINARY) = CAST(DATABASE() AS BINARY))`

func requireMySQLAssignmentTable(ctx context.Context, q queries, table, columns string) error {
	var engine sql.NullString
	err := q.QueryRowContext(ctx, `SELECT engine FROM information_schema.tables WHERE `+assignmentMySQLCatalogScope+` AND table_name = ?`, table).Scan(&engine)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if engine.String != "InnoDB" {
		return fmt.Errorf("%w: %s must be an InnoDB table", ErrAssignmentCutover, table)
	}
	if columns == "" {
		return nil
	}
	var actual string
	err = q.QueryRowContext(ctx, `SELECT GROUP_CONCAT(CONCAT(column_name, ':', column_type,
		CASE WHEN extra LIKE '%STORED GENERATED%' THEN CONCAT('=',
			LOWER(REPLACE(REPLACE(generation_expression, CHAR(96), ''), ' ', '')))
		WHEN is_nullable = 'NO' THEN '!' ELSE '?' END) ORDER BY ordinal_position SEPARATOR ',')
		FROM information_schema.columns WHERE `+assignmentMySQLCatalogScope+` AND table_name = ?`, table).Scan(&actual)
	if err != nil {
		return err
	}
	if actual != columns {
		return fmt.Errorf("%w: unexpected columns in %s", ErrAssignmentCutover, table)
	}
	return nil
}

var mysqlAssignmentTables = [...]struct{ table, columns, uniqueKey string }{
	{"execution_tasks", "", "id"},
	{"execution_workload_assignment_namespaces", "namespace:varbinary(63)!", "namespace"},
	{"execution_assignment_workload_owners", "namespace:varbinary(63)!,workload_id:longblob!,owner_id:longblob!,workload_hash:binary(32)=unhex(sha2(workload_id,256))", "namespace,workload_hash"},
	{"execution_workload_assignments", "namespace:varbinary(63)!,owner_id:longblob!,workload_id:longblob!,owner_hash:binary(32)=unhex(sha2(owner_id,256)),revision:bigint!", "namespace,owner_hash"},
	{"execution_workload_assignment_receipts", "namespace:varbinary(63)!,operator_id:longblob!,request_id:longblob!,operator_hash:binary(32)=unhex(sha2(operator_id,256)),request_hash:binary(32)=unhex(sha2(request_id,256)),action:varchar(5)!,owner_id:longblob!,workload_id:longblob!,expected_revision:bigint!,committed_revision:bigint!", "namespace,operator_hash,request_hash"},
	{"execution_task_inbox_consumers", "task_id:varbinary(64)!,workload_id:longblob!", "task_id"},
	{"execution_workload_assignment_format", "id:int!,version:int!", "id"},
}

func verifyMySQLAssignmentStorage(ctx context.Context, q queries) error {
	for _, expected := range mysqlAssignmentTables {
		if err := requireMySQLAssignmentTable(ctx, q, expected.table, expected.columns); err != nil {
			return err
		}
		var unique bool
		// GROUP_CONCAT skips NULL, including the column_name of a functional key part.
		arity := strings.Count(expected.uniqueKey, ",") + 1
		if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.statistics
			WHERE `+assignmentMySQLCatalogScope+` AND table_name = ? AND non_unique = 0
			GROUP BY index_name HAVING COUNT(*) = ? AND COUNT(*) = COUNT(column_name)
			AND GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') = ?
			AND SUM(sub_part IS NOT NULL) = 0)`, expected.table, arity, expected.uniqueKey).Scan(&unique); err != nil {
			return err
		}
		if !unique {
			return fmt.Errorf("%w: missing exact key in %s", ErrAssignmentCutover, expected.table)
		}
	}
	var linked bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.key_column_usage k
		JOIN information_schema.referential_constraints r ON r.constraint_schema = k.constraint_schema
			AND r.table_name = k.table_name AND r.constraint_name = k.constraint_name
		WHERE k.table_schema = DATABASE() AND k.table_name = 'execution_task_inbox_consumers' AND k.column_name = 'task_id'
			AND k.referenced_table_schema = DATABASE() AND k.referenced_table_name = 'execution_tasks' AND k.referenced_column_name = 'id'
			AND r.delete_rule IN ('NO ACTION', 'RESTRICT') AND r.update_rule IN ('NO ACTION', 'RESTRICT'))`).Scan(&linked); err != nil {
		return err
	}
	if !linked {
		return fmt.Errorf("%w: Task consumer binding has no exact Task foreign key", ErrAssignmentCutover)
	}
	return nil
}
