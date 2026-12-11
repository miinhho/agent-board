package gateway

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

const gatewayPostgresSchemaLock = `SELECT pg_advisory_xact_lock(1150154945, 1)`

const createGrantPageIndex = `CREATE INDEX gateway_grants_permission_page ON gateway_grants(namespace, permission, kind, subject)`

func ensureSQLiteGrantPageIndex(ctx context.Context, db *sql.DB) error {
	found, err := inspectGrantPageIndex(ctx, db, "sqlite")
	if found || err != nil {
		return err
	}
	// The SQLite opener configures BEGIN IMMEDIATE for writes.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := ensureGrantPageIndex(ctx, tx, "sqlite"); err != nil {
		return err
	}
	return tx.Commit()
}

func ensurePostgresGatewayUpgrade(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, gatewayPostgresSchemaLock); err != nil {
		return err
	}
	if err := ensureGrantPageIndex(ctx, tx, "postgres"); err != nil {
		return err
	}
	return tx.Commit()
}

func ensureGrantPageIndex(ctx context.Context, conn schemainit.Conn, driver string) error {
	found, err := inspectGrantPageIndex(ctx, conn, driver)
	if found || err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, createGrantPageIndex)
	return err
}

func inspectGrantPageIndex(ctx context.Context, conn schemainit.Conn, driver string) (bool, error) {
	var found, matches bool
	var err error
	switch driver {
	case "mysql":
		found, matches, err = inspectMySQLGrantPageIndex(ctx, conn)
	case "postgres":
		err = conn.QueryRowContext(ctx, postgresGrantPageCatalog).Scan(&found, &matches)
	default:
		err = conn.QueryRowContext(ctx, sqliteGrantPageCatalog).Scan(&found, &matches)
	}
	if err == nil && found && !matches {
		err = fmt.Errorf("%w: unexpected gateway_grants_permission_page definition", schemainit.ErrIncompatible)
	}
	return found, err
}

const sqliteGrantPageCatalog = `SELECT EXISTS (
    SELECT 1 FROM main.sqlite_schema WHERE type='index' AND name='gateway_grants_permission_page' COLLATE NOCASE
), EXISTS (
    SELECT 1 FROM pragma_index_list('gateway_grants', 'main') i
    WHERE i.name='gateway_grants_permission_page' COLLATE NOCASE AND i."unique"=0 AND i.partial=0
      AND (SELECT group_concat(COALESCE(name || ':' || upper(coll) || ':' || "desc", '?'), ',' ORDER BY seqno)
           FROM pragma_index_xinfo(i.name, 'main') WHERE "key"=1)
          = 'namespace:BINARY:0,permission:BINARY:0,kind:BINARY:0,subject:BINARY:0'
)`

func inspectMySQLGrantPageIndex(ctx context.Context, conn schemainit.Conn) (bool, bool, error) {
	rows, err := conn.QueryContext(ctx, mysqlGrantPageCatalog)
	if err != nil {
		return false, false, err
	}
	defer func() { _ = rows.Close() }()
	want := [...]string{"namespace", "permission", "kind", "subject"}
	count := 0
	for rows.Next() {
		var position int
		var name sql.NullString
		var usable bool
		if err := rows.Scan(&position, &name, &usable); err != nil {
			return false, false, err
		}
		if count == len(want) || position != count+1 || !name.Valid || name.String != want[count] || !usable {
			return true, false, nil
		}
		count++
	}
	return count != 0, count == len(want), rows.Err()
}

const mysqlGrantPageCatalog = `SELECT s.SEQ_IN_INDEX, s.COLUMN_NAME, COALESCE(
    s.NON_UNIQUE=1 AND s.SUB_PART IS NULL AND s.COLLATION='A' AND s.INDEX_TYPE='BTREE'
    AND s.IS_VISIBLE='YES' AND s.EXPRESSION IS NULL AND c.DATA_TYPE='varbinary' AND c.COLLATION_NAME IS NULL, FALSE)
FROM information_schema.statistics s
LEFT JOIN information_schema.columns c ON CAST(c.TABLE_SCHEMA AS BINARY)=CAST(s.TABLE_SCHEMA AS BINARY)
    AND CAST(c.TABLE_NAME AS BINARY)=CAST(s.TABLE_NAME AS BINARY) AND c.COLUMN_NAME=s.COLUMN_NAME
WHERE s.TABLE_SCHEMA=DATABASE() AND (@@lower_case_table_names<>0 OR CAST(s.TABLE_SCHEMA AS BINARY)=CAST(DATABASE() AS BINARY))
    AND s.TABLE_NAME='gateway_grants' AND s.INDEX_NAME='gateway_grants_permission_page'
ORDER BY s.SEQ_IN_INDEX LIMIT 5`

const postgresGrantPageCatalog = `WITH candidate AS (
    SELECT c.oid, c.relam FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
    WHERE n.nspname=pg_catalog.current_schema() AND c.relname='gateway_grants_permission_page'
)
SELECT EXISTS (SELECT 1 FROM candidate), EXISTS (
    SELECT 1 FROM candidate c JOIN pg_catalog.pg_index i ON i.indexrelid=c.oid
    JOIN pg_catalog.pg_am m ON m.oid=c.relam
    WHERE i.indrelid='gateway_grants'::regclass AND m.amname='btree'
      AND i.indisvalid AND i.indisready AND NOT i.indisunique AND i.indpred IS NULL
      AND i.indnkeyatts=4 AND i.indnatts=4
      AND (SELECT array_agg(a.attname::text ORDER BY k.n)
           FROM generate_series(0,3) AS k(n)
           JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[k.n]
           JOIN pg_catalog.pg_opclass o ON o.oid=i.indclass[k.n]
           WHERE i.indcollation[k.n]=a.attcollation AND i.indoption[k.n]=0 AND o.opcdefault)
          = ARRAY['namespace','permission','kind','subject']
)`
