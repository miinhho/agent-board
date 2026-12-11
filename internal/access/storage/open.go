// Package storage owns the Access authority's SQL persistence and transfers.
package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

//go:embed sql/sqlite/schema.sql
var sqliteSchema string

//go:embed sql/mysql/schema.sql
var mysqlSchema string

//go:embed sql/postgres/schema.sql
var postgresSchema string

var sqliteDefinitions = sqliteSchemaDefinitions()

type backend struct {
	db      *sql.DB
	id      string
	engine  string
	queries *querySet
}

var _ access.Backend = (*backend)(nil)

func (b *backend) Close() error        { return b.db.Close() }
func (b *backend) AuthorityID() string { return b.id }

func (b *backend) Read(ctx context.Context, read func(access.Reader) error) error {
	options := sql.TxOptions{ReadOnly: true}
	if b.engine != "sqlite" {
		options.Isolation = sql.LevelRepeatableRead
	}
	tx, err := b.db.BeginTx(ctx, &options)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	return read(records{db: tx, q: b.queries})
}

func (b *backend) Write(ctx context.Context, write func(access.Writer) error) error {
	var options sql.TxOptions
	if b.engine != "sqlite" {
		// Lock the authority before taking any application reads. Read committed
		// makes a waiter see the prior writer's credential and audit changes.
		options.Isolation = sql.LevelReadCommitted
	}
	tx, err := b.db.BeginTx(ctx, &options)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if b.engine != "sqlite" {
		id, err := b.queries.LockAuthority(ctx, tx)
		if err != nil {
			return err
		}
		if id != b.id {
			return access.ErrAuthorityMismatch
		}
	}
	if err := write(records{db: tx, q: b.queries}); err != nil {
		return err
	}
	return tx.Commit()
}

// OpenSQLite creates a pristine authority or opens an existing one for offline
// provisioning. An installed service must use OpenInstalledSQLite.
func OpenSQLite(ctx context.Context, path string) (*access.Store, error) {
	b, err := openSQLite(ctx, path, "", false)
	if err != nil {
		return nil, err
	}
	return access.NewStore(b, time.Now), nil
}

// InitializeSQLite installs a new, empty Access authority. The caller must
// hold exclusive custody of the dedicated state directory throughout.
func InitializeSQLite(ctx context.Context, path string) (string, error) {
	if err := schemainit.CreateSQLite(ctx, path, "access", sqliteSchema); err != nil {
		return "", err
	}
	return InspectSQLiteAuthority(ctx, path)
}

// InspectSQLiteAuthority reads the public ID of a stopped, checkpointed Access
// authority without opening it for writes. It does not establish trust in the
// file; the caller must hold exclusive filesystem custody.
func InspectSQLiteAuthority(ctx context.Context, path string) (string, error) {
	var id string
	err := schemainit.InspectColdSQLite(ctx, path, "access", func(ctx context.Context, conn schemainit.Conn) error {
		var err error
		id, err = authorityID(ctx, conn, &sqliteQueries, "")
		if err != nil {
			return err
		}
		return validateSQLiteLayout(ctx, conn)
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// OpenInstalledSQLite opens the exact authority without initialization or
// repair. The caller must hold exclusive custody of the database and sidecars.
func OpenInstalledSQLite(ctx context.Context, path, pin string) (*access.Store, error) {
	b, err := openSQLite(ctx, path, pin, true)
	if err != nil {
		return nil, err
	}
	return access.NewStore(b, time.Now), nil
}

func openSQLite(ctx context.Context, path, pin string, installed bool) (*backend, error) {
	if path == "" || path == ":memory:" || installed && pin == "" {
		return nil, access.ErrInvalidArgument
	}
	validate := func(ctx context.Context, conn schemainit.Conn) error {
		return validateSQLite(ctx, conn, pin)
	}
	var db *sql.DB
	var err error
	if installed {
		db, err = schemainit.OpenExistingSQLite(ctx, path, "access", validate)
	} else {
		db, err = schemainit.OpenValidatedSQLite(ctx, path, "access", sqliteSchema, validate)
	}
	if err != nil {
		return nil, fmt.Errorf("open access SQLite authority: %w", err)
	}
	return finishOpen(ctx, db, "sqlite", &sqliteQueries, pin)
}

func finishOpen(ctx context.Context, db *sql.DB, engine string, q *querySet, pin string) (*backend, error) {
	id, err := authorityID(ctx, db, q, pin)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &backend{db: db, id: id, engine: engine, queries: q}, nil
}

func authorityID(ctx context.Context, db queryConn, q *querySet, pin string) (string, error) {
	id, err := q.AuthorityID(ctx, db)
	if err != nil {
		return "", fmt.Errorf("read access authority ID: %w", err)
	}
	if id == "" || pin != "" && id != pin {
		return "", access.ErrAuthorityMismatch
	}
	return id, nil
}

func validateSQLite(ctx context.Context, db queryConn, pin string) error {
	if _, err := authorityID(ctx, db, &sqliteQueries, pin); err != nil {
		return err
	}
	return validateSQLiteLayout(ctx, db)
}

func validateSQLiteLayout(ctx context.Context, db queryConn) error {
	rows, err := db.QueryContext(ctx, `SELECT name, sql FROM sqlite_schema
WHERE sql IS NOT NULL AND substr(tbl_name, 1, 7) = 'access_' AND name <> 'access_schema_namespace_v1'`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	n := 0
	for rows.Next() {
		var name, definition string
		if err := rows.Scan(&name, &definition); err != nil {
			return err
		}
		if sqliteDefinitions[name] != strings.Join(strings.Fields(definition), " ") {
			return fmt.Errorf("incompatible Access SQLite object %q: %w", name, schemainit.ErrIncompatible)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != len(sqliteDefinitions) {
		return schemainit.ErrIncompatible
	}
	return nil
}

func sqliteSchemaDefinitions() map[string]string {
	out := make(map[string]string)
	for statement := range strings.SplitSeq(sqliteSchema, ";") {
		parts := strings.Fields(statement)
		if len(parts) > 2 && parts[0] == "CREATE" {
			out[parts[2]] = strings.Join(parts, " ")
		}
	}
	return out
}

// OpenServer creates a pristine server authority or reopens one for offline
// provisioning. Service startup must use OpenInstalledServer.
func OpenServer(ctx context.Context, engine, dsn string) (*access.Store, error) {
	q, schema, err := serverDialect(engine)
	if err != nil {
		return nil, err
	}
	db, err := serverdb.Open(ctx, engine, dsn)
	if err != nil {
		return nil, err
	}
	var random [16]byte
	rand.Read(random[:])
	id := hex.EncodeToString(random[:])
	b, err := openServer(ctx, db, engine, schema, q, "", false, func(dst queryConn) error {
		return q.InsertAuthority(ctx, dst, id)
	})
	if err != nil {
		return nil, err
	}
	return access.NewStore(b, time.Now), nil
}

// OpenInstalledServer never initializes an absent authority. Connector binds
// the chosen server endpoint and database credentials independently of the pin.
func OpenInstalledServer(ctx context.Context, connector serverdb.Connector, pin string) (*access.Store, error) {
	q, schema, err := serverDialect(connector.Driver())
	if err != nil || pin == "" {
		return nil, access.ErrInvalidArgument
	}
	db, err := connector.Open(ctx)
	if err != nil {
		return nil, err
	}
	b, err := openServer(ctx, db, connector.Driver(), schema, q, pin, false, nil)
	if err != nil {
		return nil, err
	}
	return access.NewStore(b, time.Now), nil
}

func serverDialect(engine string) (*querySet, string, error) {
	switch engine {
	case "mysql":
		return &mysqlQueries, mysqlSchema, nil
	case "postgres":
		return &postgresQueries, postgresSchema, nil
	default:
		return nil, "", access.ErrInvalidArgument
	}
}

func openServer(ctx context.Context, db *sql.DB, engine, schema string, q *querySet, pin string, freshOnly bool, initialize func(queryConn) error) (*backend, error) {
	var fresh bool
	const postgresInitLock = `SELECT pg_advisory_xact_lock(hashtextextended('agent-board.schema:access', 0))`
	err := schemainit.InitInstalledServer(ctx, db, engine, "access", "access", postgresInitLock, func(conn schemainit.Conn, current bool) error {
		fresh = !current
		if !current {
			if initialize == nil {
				return schemainit.ErrIncompatible
			}
			return nil
		}
		if freshOnly {
			return fmt.Errorf("access transfer destination is not fresh: %w", schemainit.ErrIncompatible)
		}
		if _, err := authorityID(ctx, conn, q, pin); err != nil {
			return err
		}
		return validateServerLayout(ctx, conn, engine)
	}, func(conn schemainit.Conn) error {
		if !fresh {
			return nil
		}
		for statement := range strings.SplitSeq(schema, ";") {
			if statement = strings.TrimSpace(statement); statement == "" {
				continue
			}
			if _, err := conn.ExecContext(ctx, statement); err != nil {
				return err
			}
		}
		if session, ok := conn.(*sql.Conn); ok {
			// MySQL commits DDL independently. Import all authority rows in one
			// transaction before the session releases the schema lock. If import
			// fails, the incomplete layout has no authority and cannot reopen.
			tx, err := session.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback() }()
			if err := initialize(tx); err != nil {
				return err
			}
			return tx.Commit()
		}
		return initialize(conn)
	})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open access %s authority: %w", engine, err), db.Close())
	}
	return finishOpen(ctx, db, engine, q, pin)
}
