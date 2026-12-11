package storage

import (
	"context"
	"fmt"
	"slices"
)

const mysqlExecutionCatalog = `SELECT table_name, IF(table_type = 'BASE TABLE', 'r', 'view') FROM information_schema.tables WHERE ` + assignmentMySQLCatalogScope + `
UNION ALL SELECT routine_name, 'routine' FROM information_schema.routines WHERE routine_schema = DATABASE()
	AND (@@lower_case_table_names != 0 OR CAST(routine_schema AS BINARY) = CAST(DATABASE() AS BINARY))
UNION ALL SELECT trigger_name, 'trigger' FROM information_schema.triggers WHERE trigger_schema = DATABASE()
	AND (@@lower_case_table_names != 0 OR CAST(trigger_schema AS BINARY) = CAST(DATABASE() AS BINARY))
UNION ALL SELECT event_name, 'event' FROM information_schema.events WHERE event_schema = DATABASE()
	AND (@@lower_case_table_names != 0 OR CAST(event_schema AS BINARY) = CAST(DATABASE() AS BINARY))`

const postgresExecutionCatalog = `SELECT c.relname, CASE WHEN c.relpersistence = 'p' THEN c.relkind::text ELSE 'nonpersistent relation' END
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid
WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S', 'c')
UNION ALL SELECT p.proname, 'routine' FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON p.pronamespace = n.oid WHERE n.nspname = current_schema()
UNION ALL SELECT t.typname, 'type' FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON t.typnamespace = n.oid
WHERE n.nspname = current_schema() AND t.typrelid = 0 AND t.typelem = 0
UNION ALL SELECT t.tgname, 'trigger' FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON t.tgrelid = c.oid
JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid WHERE n.nspname = current_schema() AND NOT t.tgisinternal`

func installedTablePrefix(ctx context.Context, q queries) (int, error) {
	catalog := postgresExecutionCatalog
	if q.driver == "mysql" {
		catalog = mysqlExecutionCatalog
	}
	rows, err := q.conn.QueryContext(ctx, catalog)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	var present [len(installedServerTables)]bool
	var sequence bool
	count := 0
	for rows.Next() {
		var name, kind string
		if err := rows.Scan(&name, &kind); err != nil {
			return 0, err
		}
		if q.driver == "postgres" && kind == "S" && name == "execution_runs_rowid_seq" {
			sequence = true
			continue
		}
		index := slices.Index(installedServerTables[:], name)
		if kind != "r" || index < 0 {
			return 0, installedSchemaError(fmt.Sprintf("unexpected Execution database object %q (%s)", name, kind))
		}
		present[index] = true
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if q.driver == "postgres" && sequence != (count != 0) {
		return 0, installedSchemaError("invalid installed Run identity sequence")
	}
	for _, found := range present[:count] {
		if !found {
			return 0, installedSchemaError("unexpected installed Execution table order")
		}
	}
	return count, nil
}

func verifyPostgresInstalledLayout(ctx context.Context, q queries, tables int) error {
	if tables != len(installedServerTables) {
		return installedSchemaError("incomplete installed PostgreSQL layout")
	}
	var indexes, marker, phase, columns, primary, link, nonempty, identity bool
	if err := q.conn.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) = 7 FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND (
			(tablename = 'execution_tasks' AND indexname IN ('execution_tasks_due', 'execution_tasks_discovery')) OR
			(tablename = 'execution_runs' AND indexname IN ('execution_runs_ready', 'execution_runs_attempt_ends', 'execution_runs_deadline', 'execution_runs_history')) OR
			(tablename = 'execution_command_stops' AND indexname = 'execution_command_stops_pending'))),
		(SELECT COUNT(*) = 1 AND COUNT(CASE WHEN attname = 'version' AND atttypid = 'integer'::regtype AND attnotnull THEN 1 END) = 1
			FROM pg_catalog.pg_attribute WHERE attrelid = 'execution_installed_schema_namespace_v1'::regclass AND attnum > 0 AND NOT attisdropped),
		(SELECT COUNT(*) = 2 AND COUNT(CASE WHEN attnotnull AND (
			(attname = 'id' AND atttypid = 'integer'::regtype) OR
			(attname = 'phase' AND format_type(atttypid, atttypmod) = 'character varying(12)' AND attcollation = '"C"'::regcollation)
			) THEN 1 END) = 2 FROM pg_catalog.pg_attribute WHERE attrelid = 'execution_installed_format'::regclass AND attnum > 0 AND NOT attisdropped),
		(SELECT COUNT(*) = 2 AND COUNT(CASE WHEN atttypid = 'bytea'::regtype AND attnotnull AND (
			(attnum = 1 AND attname = 'run_id') OR (attnum = 2 AND attname = 'workload_id')) THEN 1 END) = 2
			FROM pg_catalog.pg_attribute WHERE attrelid = 'execution_run_workloads'::regclass AND attnum > 0 AND NOT attisdropped),
		EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid = 'execution_run_workloads'::regclass AND contype = 'p' AND conkey = ARRAY[1::smallint]),
		EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid = 'execution_run_workloads'::regclass AND contype = 'f'
			AND conkey = ARRAY[1::smallint] AND confrelid = 'execution_runs'::regclass AND confkey = ARRAY[1::smallint]
			AND convalidated AND confupdtype = 'a' AND confdeltype = 'a'),
		EXISTS(SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid = 'execution_run_workloads'::regclass AND contype = 'c'
			AND convalidated AND pg_get_expr(conbin, conrelid) = '(octet_length(workload_id) > 0)'),
		COALESCE(pg_get_serial_sequence('execution_runs', 'rowid')::regclass = 'execution_runs_rowid_seq'::regclass, FALSE)`).Scan(
		&indexes, &marker, &phase, &columns, &primary, &link, &nonempty, &identity); err != nil {
		return err
	}
	if !indexes || !marker || !phase || !columns || !primary || !link || !nonempty || !identity {
		return installedSchemaError("invalid installed PostgreSQL Run storage")
	}
	return nil
}
