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

func ensurePostgresGrantPageIndex(ctx context.Context, db *sql.DB) error {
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
	query := sqliteGrantPageCatalog
	switch driver {
	case "mysql":
		query = mysqlGrantPageCatalog
	case "postgres":
		query = postgresGrantPageCatalog
	}
	var found, matches bool
	err := conn.QueryRowContext(ctx, query).Scan(&found, &matches)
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

const mysqlGrantPageCatalog = `SELECT COUNT(*)>0, COALESCE(GROUP_CONCAT(
    CASE WHEN NON_UNIQUE=1 AND SUB_PART IS NULL AND COLLATION='A' AND INDEX_TYPE='BTREE' AND IS_VISIBLE='YES'
    THEN COLUMN_NAME ELSE '?' END ORDER BY SEQ_IN_INDEX), '')='namespace,permission,kind,subject'
FROM information_schema.statistics
WHERE TABLE_SCHEMA=DATABASE() AND (@@lower_case_table_names<>0 OR CAST(TABLE_SCHEMA AS BINARY)=CAST(DATABASE() AS BINARY))
    AND TABLE_NAME='gateway_grants' AND INDEX_NAME='gateway_grants_permission_page'`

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
