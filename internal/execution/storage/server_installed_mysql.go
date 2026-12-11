package storage

import (
	"context"
	"regexp"
	"strings"
)

// Compare catalog properties rather than SHOW CREATE output (which includes
// server-version formatting, character set defaults and auto-increment values).
// In particular, a same-name, nontransactional or malformed table is not a
// resumable CREATE TABLE IF NOT EXISTS.
var mysqlInstalledCore = map[string]struct{ columns, keys, links, checks string }{
	installedServerMarker: {columns: "version:int!"},
	installedServerPhase:  {"id:int!,phase:varchar(12)!@ascii_bin", "p:id", "", "(id=1)|(phase='ready')"},
	"execution_capacity":  {"id:int!", "p:id", "", "(id=1)"},
	"execution_tasks": {
		columns: "id:varbinary(64)!,namespace:longblob!,owner:longblob!,request_key:binary(32)!,spec:longblob!,created_at:bigint!,initial_run_id:varbinary(64)!:,subscription:longblob!,next_at:bigint!:0,namespace_hash:binary(32)=unhex(sha2(namespace,256)),owner_hash:binary(32)=unhex(sha2(owner,256)),subscription_hash:binary(32)=unhex(sha2(nullif(subscription,''),256))",
		keys:    "i:next_at,id|p:id|u:request_key,namespace_hash,owner_hash|u:subscription_hash,namespace_hash,owner_hash",
	},
	"execution_runs": {
		columns: "id:varbinary(64)!,rowid:bigint!+,task_id:varbinary(64)!,trigger:varchar(32)!@ascii_bin,trigger_key:binary(32)!,status:varchar(32)!@ascii_bin,created_at:bigint!,ready_at:bigint!,deadline:bigint!,finished_at:bigint!:0,active_attempt:varbinary(64)!:,attempt_ends:bigint!:0,attempt_count:int!:0,failures:int!:0,wait_key:longblob!:x'',input:longblob?,checkpoint:longblob?,signal:longblob?,exit_code:int?,error:varchar(255)!:,trace_context:text!",
		keys:    "i:status,attempt_ends|i:status,deadline|i:status,ready_at,id|i:task_id,rowid|p:id|u:rowid|u:task_id,trigger,trigger_key",
		links:   "task_id>execution_tasks.id",
	},
	"execution_attempts": {
		columns: "id:varbinary(64)!,run_id:varbinary(64)!,number:int!,status:varchar(32)!@ascii_bin,started_at:bigint!,deadline:bigint!,finished_at:bigint!:0,exit_code:int?,error:varchar(255)!:,command_tracked:tinyint(1)!:0",
		keys:    "p:id|u:run_id,number",
		links:   "run_id>execution_runs.id",
	},
	"execution_waits": {
		columns: "run_id:varbinary(64)!,key:binary(32)!,prepared_by:varbinary(64)!,registered_by:varbinary(64)?,message_id:binary(32)?,payload:longblob?",
		keys:    "i:prepared_by|i:registered_by|p:run_id,key",
		links:   "prepared_by>execution_attempts.id|registered_by>execution_attempts.id|run_id>execution_runs.id",
	},
	"execution_receipts": {
		columns: "task_id:varbinary(64)!,message_id:binary(32)!,run_id:varbinary(64)!,wait_key:longblob!,payload_hash:binary(32)!",
		keys:    "i:run_id|p:task_id,message_id",
		links:   "run_id>execution_runs.id|task_id>execution_tasks.id",
	},
	"execution_command_stops": {
		"run_id:varbinary(64)!,attempt_id:varbinary(64)!,state:varchar(32)!@ascii_bin", "i:attempt_id|p:run_id",
		"attempt_id>execution_attempts.id|run_id>execution_runs.id", "(statein('pending','confirmed','unconfirmed'))",
	},
	"execution_workload_assignment_namespaces": {"namespace:varbinary(63)!", "p:namespace", "", ""},
	"execution_assignment_workload_owners":     {"namespace:varbinary(63)!,workload_id:longblob!,owner_id:longblob!,workload_hash:binary(32)=unhex(sha2(workload_id,256))", "u:namespace,workload_hash", "", ""},
	"execution_workload_assignments":           {"namespace:varbinary(63)!,owner_id:longblob!,workload_id:longblob!,owner_hash:binary(32)=unhex(sha2(owner_id,256)),revision:bigint!", "u:namespace,owner_hash", "", "(revision>0)"},
	"execution_workload_assignment_receipts":   {"namespace:varbinary(63)!,operator_id:longblob!,request_id:longblob!,operator_hash:binary(32)=unhex(sha2(operator_id,256)),request_hash:binary(32)=unhex(sha2(request_id,256)),action:varchar(5)!,owner_id:longblob!,workload_id:longblob!,expected_revision:bigint!,committed_revision:bigint!", "u:namespace,operator_hash,request_hash", "", "(actionin('set','clear'))|(committed_revision=(expected_revision+1))|(expected_revision>=0)"},
	"execution_task_inbox_consumers":           {"task_id:varbinary(64)!,workload_id:longblob!", "p:task_id", "task_id>execution_tasks.id", ""},
	"execution_workload_assignment_format":     {"id:int!,version:int!", "p:id", "", "(id=1)"},
	"execution_run_workloads":                  {"run_id:varbinary(64)!,workload_id:longblob!", "p:run_id", "run_id>execution_runs.id", "(length(workload_id)>0)"},
	"execution_command_stop_dispatch":          {"run_id:varbinary(64)!,lease_id:varchar(64)!,lease_until:bigint!,retry_at:bigint!", "p:run_id", "run_id>execution_command_stops.run_id:cascade", ""},
}

const assignmentMySQLCatalogScope = `table_schema = DATABASE()
	AND (@@lower_case_table_names != 0 OR CAST(table_schema AS BINARY) = CAST(DATABASE() AS BINARY))`

const mysqlInstalledTableSignatures = `WITH table_columns AS (
	SELECT table_name, GROUP_CONCAT(CONCAT(column_name, ':', column_type,
		CASE WHEN extra LIKE '%STORED GENERATED%' THEN CONCAT('=', generation_expression)
		WHEN is_nullable = 'NO' THEN '!' ELSE '?' END,
		CASE WHEN extra = 'auto_increment' THEN '+' WHEN extra IN ('', 'DEFAULT_GENERATED', 'STORED GENERATED') THEN '' ELSE '*' END,
		IF(column_name IN ('phase','trigger','status','state'), CONCAT('@', collation_name), ''),
		IF(column_default IS NULL, '', CONCAT(':', column_default))) ORDER BY ordinal_position SEPARATOR ',') AS sig
	FROM information_schema.columns WHERE ` + assignmentMySQLCatalogScope + ` GROUP BY table_name
), table_indexes AS (
	SELECT table_name, CONCAT(CASE WHEN index_name = 'PRIMARY' THEN 'p:' WHEN non_unique = 0 THEN 'u:' ELSE 'i:' END,
		GROUP_CONCAT(CONCAT(COALESCE(column_name,''), IF(sub_part IS NULL AND collation = 'A' AND is_visible = 'YES', '', '*'))
		ORDER BY seq_in_index SEPARATOR ',')) AS sig FROM information_schema.statistics
	WHERE ` + assignmentMySQLCatalogScope + ` AND index_name NOT IN ('execution_tasks_discovery', 'execution_command_stops_pending')
	GROUP BY table_name, index_name, non_unique
), table_keys AS (
	SELECT table_name, GROUP_CONCAT(sig ORDER BY CAST(sig AS BINARY) SEPARATOR '|') AS sig FROM table_indexes GROUP BY table_name
), table_links AS (
	SELECT k.table_name, GROUP_CONCAT(CONCAT(k.column_name, '>', k.referenced_table_name, '.', k.referenced_column_name,
		CASE WHEN k.referenced_table_schema <> DATABASE()
		OR (@@lower_case_table_names = 0 AND CAST(k.referenced_table_schema AS BINARY) <> CAST(DATABASE() AS BINARY))
		OR k.ordinal_position <> 1 OR r.update_rule NOT IN ('NO ACTION', 'RESTRICT') THEN '*'
		WHEN r.delete_rule = 'CASCADE' THEN ':cascade' WHEN r.delete_rule IN ('NO ACTION', 'RESTRICT') THEN '' ELSE '*' END)
		ORDER BY CAST(k.column_name AS BINARY) SEPARATOR '|') AS sig
	FROM information_schema.key_column_usage k JOIN information_schema.referential_constraints r
	USING (constraint_schema, table_name, constraint_name)
	WHERE k.` + assignmentMySQLCatalogScope + ` GROUP BY k.table_name
), table_checks AS (
	SELECT c.table_name, GROUP_CONCAT(CONCAT(cc.check_clause, IF(c.enforced = 'YES', '', '*'))
		ORDER BY CAST(cc.check_clause AS BINARY) SEPARATOR '|') AS sig
	FROM information_schema.table_constraints c JOIN information_schema.check_constraints cc
	USING (constraint_catalog, constraint_schema, constraint_name)
	WHERE c.` + assignmentMySQLCatalogScope + ` GROUP BY c.table_name
)
SELECT t.table_name, t.engine, col.sig, COALESCE(idx.sig, ''), COALESCE(fk.sig, ''), COALESCE(ck.sig, '')
FROM information_schema.tables t JOIN table_columns col USING (table_name)
LEFT JOIN table_keys idx USING (table_name) LEFT JOIN table_links fk USING (table_name)
LEFT JOIN table_checks ck USING (table_name) WHERE t.` + assignmentMySQLCatalogScope

var mysqlLiteralIntroducer = regexp.MustCompile(`_[a-z0-9]+'`)

func normalizeMySQLSignature(s string) string {
	return mysqlLiteralIntroducer.ReplaceAllString(mysqlSignatureReplacer.Replace(strings.ToLower(s)), "'")
}

var mysqlSignatureReplacer = strings.NewReplacer("`", "", " ", "", `\'`, "'")

func verifyMySQLInstalledTables(ctx context.Context, q queries, tables int) error {
	rows, err := q.conn.QueryContext(ctx, mysqlInstalledTableSignatures)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	checked := 0
	for rows.Next() {
		var name, engine, columns, keys, links, checks string
		if err := rows.Scan(&name, &engine, &columns, &keys, &links, &checks); err != nil {
			return err
		}
		expected, known := mysqlInstalledCore[name]
		if !known || engine != "InnoDB" || normalizeMySQLSignature(columns) != expected.columns || keys != expected.keys || links != expected.links || normalizeMySQLSignature(checks) != expected.checks {
			return installedSchemaError("invalid InnoDB layout for " + name)
		}
		checked++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if checked != tables {
		return installedSchemaError("incomplete installed MySQL table metadata")
	}
	return nil
}

func verifyMySQLInstalledRuntimeIndexes(ctx context.Context, q queries, tables int, ready bool) error {
	rows, err := q.conn.QueryContext(ctx, `SELECT table_name, index_name,
		GROUP_CONCAT(CONCAT(COALESCE(column_name, ''), IF(sub_part IS NULL AND collation = 'A' AND is_visible = 'YES' AND non_unique = 1, '', '*'))
		ORDER BY seq_in_index SEPARATOR ',') FROM information_schema.statistics WHERE `+assignmentMySQLCatalogScope+`
		AND index_name IN ('execution_tasks_discovery', 'execution_command_stops_pending') GROUP BY table_name, index_name`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	var discovery, stop bool
	for rows.Next() {
		var table, index, columns string
		if err := rows.Scan(&table, &index, &columns); err != nil {
			return err
		}
		switch {
		case table == "execution_tasks" && index == taskDiscoveryIndex && columns == "namespace_hash,owner_hash,created_at,id":
			discovery = true
		case table == "execution_command_stops" && index == "execution_command_stops_pending" && columns == "state,run_id":
			stop = true
		default:
			return installedSchemaError("invalid installed runtime index " + index)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if (discovery && tables < len(installedServerTables)-1) || (stop && (!discovery || tables != len(installedServerTables))) || (ready && (!discovery || !stop)) {
		return installedSchemaError("invalid installed MySQL runtime index layout")
	}
	return nil
}
