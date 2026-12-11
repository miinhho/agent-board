package storage

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

//go:embed sql/postgres/schema_lock.sql
var gatewayPostgresSchemaLock string

//go:embed sql/grant_page_index.sql
var createGrantPageIndex string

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

func ensurePostgresGatewayIndex(ctx context.Context, db *sql.DB) error {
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

//go:embed sql/sqlite/grant_page_catalog.sql
var sqliteGrantPageCatalog string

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

//go:embed sql/mysql/grant_page_catalog.sql
var mysqlGrantPageCatalog string

//go:embed sql/postgres/grant_page_catalog.sql
var postgresGrantPageCatalog string

//go:embed sql/sqlite/published_revision_index.sql
var sqlitePublishedRevisionIndex string

func ensureSQLitePublishedRevisionIndex(ctx context.Context, db *sql.DB) error {
	found, err := inspectSQLitePublishedRevisionIndex(ctx, db)
	if found || err != nil {
		return err
	}

	// The role's SQLite pool starts write transactions with BEGIN IMMEDIATE.
	// Another opener may have installed the index since the first check.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	found, err = inspectSQLitePublishedRevisionIndex(ctx, tx)
	if err != nil {
		return err
	}
	if !found {
		if _, err := tx.ExecContext(ctx, sqlitePublishedRevisionIndex); err != nil {
			return err
		}
	}
	return tx.Commit()
}

//go:embed sql/sqlite/publication_index_catalog.sql
var sqlitePublicationIndexCatalog string

func inspectSQLitePublishedRevisionIndex(ctx context.Context, conn schemainit.Conn) (bool, error) {
	var found, matches bool
	err := conn.QueryRowContext(ctx, sqlitePublicationIndexCatalog).Scan(&found, &matches)
	if err == nil && found && !matches {
		err = fmt.Errorf("%w: unexpected gateway_published_revision definition", schemainit.ErrIncompatible)
	}
	return found, err
}
