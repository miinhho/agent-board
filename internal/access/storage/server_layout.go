package storage

import (
	"context"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

const mysqlColumns = `SELECT c.table_name, c.column_name, c.data_type, c.is_nullable,
COALESCE(c.collation_name, ''), t.engine
FROM information_schema.columns c JOIN information_schema.tables t
  ON t.table_schema = c.table_schema AND t.table_name = c.table_name
WHERE c.table_schema = DATABASE()
  AND (@@lower_case_table_names != 0 OR CAST(c.table_schema AS BINARY) = CAST(DATABASE() AS BINARY))
  AND LEFT(c.table_name, 7) = 'access_' AND c.table_name <> 'access_schema_namespace_v1'
ORDER BY c.table_name, c.ordinal_position`

const postgresColumns = `SELECT i.table_name, i.column_name, i.data_type, i.is_nullable,
COALESCE(i.collation_name, ''), c.relpersistence::text
FROM information_schema.columns i JOIN pg_catalog.pg_namespace n ON n.nspname = i.table_schema
JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = i.table_name
WHERE i.table_schema = pg_catalog.current_schema()
  AND LEFT(i.table_name, 7) = 'access_' AND i.table_name <> 'access_schema_namespace_v1'
ORDER BY i.table_name, i.ordinal_position`

// Each table must retain its exact-identity column collation and durable engine.
// Nontext types are checked separately because they carry flags, opaque
// verifiers or nanosecond timestamps rather than access identifiers.
var serverColumns = map[string]string{
	"access_authority":   "singleton id",
	"access_principals":  "kind subject_id enabled access_admin",
	"access_namespaces":  "name",
	"access_assignments": "namespace kind subject_id role",
	"access_credentials": "id kind subject_id digest label issued_at expires_at revoked_at",
	"access_audit":       "sequence request_id operation principal_kind principal_id namespace credential_id actor_kind actor_id at result",
	"access_bootstrap":   "singleton request_id",
}

func validateServerLayout(ctx context.Context, conn schemainit.Conn, engine string) error {
	query, tableEngine, collation := postgresColumns, "p", "C"
	if engine == "mysql" {
		query, tableEngine, collation = mysqlColumns, "InnoDB", "utf8mb4_0900_bin"
	}
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	seen := make(map[string]string, len(serverColumns))
	for rows.Next() {
		var table, column, dataType, nullable, actualCollation, actualEngine string
		if err := rows.Scan(&table, &column, &dataType, &nullable, &actualCollation, &actualEngine); err != nil {
			return err
		}
		wantType, wantNullable, wantCollation := serverColumnType(engine, column, collation)
		if actualEngine != tableEngine || dataType != wantType || nullable != wantNullable || actualCollation != wantCollation {
			return fmt.Errorf("incompatible Access column %s.%s: %w", table, column, schemainit.ErrIncompatible)
		}
		if seen[table] != "" {
			seen[table] += " "
		}
		seen[table] += column
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(seen) != len(serverColumns) {
		return schemainit.ErrIncompatible
	}
	for table, columns := range serverColumns {
		if seen[table] != columns {
			return fmt.Errorf("incompatible Access table %s: %w", table, schemainit.ErrIncompatible)
		}
	}
	return validateServerKeys(ctx, conn, engine)
}

func serverColumnType(engine, column, collation string) (dataType, nullable, c string) {
	nullable = "NO"
	switch column {
	case "singleton", "enabled", "access_admin":
		return "smallint", nullable, ""
	case "sequence", "at", "issued_at":
		return "bigint", nullable, ""
	case "expires_at", "revoked_at":
		return "bigint", "YES", ""
	case "digest":
		if engine == "mysql" {
			return "varbinary", nullable, ""
		}
		return "bytea", nullable, ""
	case "result":
		if engine == "mysql" {
			return "longtext", nullable, collation
		}
		return "text", nullable, collation
	default:
		if engine == "mysql" {
			return "varchar", nullable, collation
		}
		return "character varying", nullable, collation
	}
}

const columnKeys = `SELECT c.table_name, c.constraint_type, k.column_name, k.ordinal_position
FROM information_schema.table_constraints c JOIN information_schema.key_column_usage k
 ON k.constraint_schema = c.constraint_schema AND k.constraint_name = c.constraint_name
 AND k.table_schema = c.table_schema AND k.table_name = c.table_name
WHERE SCHEMA_FILTER AND LEFT(c.table_name, 7) = 'access_'
 AND c.constraint_type IN ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY')
ORDER BY c.table_name,c.constraint_type,c.constraint_name,k.ordinal_position`

var serverKeys = map[string]bool{
	"access_authority PRIMARY KEY singleton":                   true,
	"access_principals PRIMARY KEY kind subject_id":            true,
	"access_namespaces PRIMARY KEY name":                       true,
	"access_assignments PRIMARY KEY namespace kind subject_id": true,
	"access_assignments FOREIGN KEY namespace":                 true,
	"access_assignments FOREIGN KEY kind subject_id":           true,
	"access_credentials PRIMARY KEY id":                        true,
	"access_credentials UNIQUE digest":                         true,
	"access_credentials FOREIGN KEY kind subject_id":           true,
	"access_audit PRIMARY KEY sequence":                        true,
	"access_audit UNIQUE request_id":                           true,
	"access_audit FOREIGN KEY actor_kind actor_id":             true,
	"access_bootstrap PRIMARY KEY singleton":                   true,
	"access_bootstrap FOREIGN KEY request_id":                  true,
}

func validateServerKeys(ctx context.Context, conn schemainit.Conn, engine string) error {
	schema := `c.table_schema = pg_catalog.current_schema()`
	if engine == "mysql" {
		schema = `c.table_schema = DATABASE() AND (@@lower_case_table_names != 0 OR CAST(c.table_schema AS BINARY) = CAST(DATABASE() AS BINARY))`
	}
	rows, err := conn.QueryContext(ctx, strings.Replace(columnKeys, "SCHEMA_FILTER", schema, 1))
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	seen := make(map[string]bool, len(serverKeys))
	var key string
	for rows.Next() {
		var table, kind, column string
		var position int
		if err := rows.Scan(&table, &kind, &column, &position); err != nil {
			return err
		}
		if position == 1 {
			if key != "" {
				seen[key] = true
			}
			key = table + " " + kind
		}
		key += " " + column
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if key != "" {
		seen[key] = true
	}
	if len(seen) != len(serverKeys) {
		return schemainit.ErrIncompatible
	}
	for want := range serverKeys {
		if !seen[want] {
			return fmt.Errorf("missing Access key %s: %w", want, schemainit.ErrIncompatible)
		}
	}
	return nil
}
