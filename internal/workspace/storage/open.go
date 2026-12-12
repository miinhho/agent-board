package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/sqlitegen"
)

//go:embed sql/sqlite/schema/001_workspace.sql
var sqliteSchema string

//go:embed sql/mysql/schema/001_workspace.sql
var mysqlSchema string

//go:embed sql/postgres/schema/001_workspace.sql
var postgresSchema string

//go:embed sql/sqlite/schema/002_create_policy.sql
var sqlitePolicySchema string

//go:embed sql/mysql/schema/002_create_policy.sql
var mysqlPolicySchema string

//go:embed sql/postgres/schema/002_create_policy.sql
var postgresPolicySchema string

const workspaceServerSchemaLock = `SELECT pg_advisory_xact_lock(hashtext('agent-board.workspace.schema'))`

func OpenSQLite(ctx context.Context, path string) (*SQLiteStore, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: a workspace database path is required", workspace.ErrInvalidArgument)
	}
	db, err := schemainit.OpenSQLite(ctx, path, "workspace", sqliteSchema)
	if err != nil {
		return nil, fmt.Errorf("open workspace database: %w", err)
	}
	return newSQLiteStore(db), nil
}

func newSQLiteStore(db *sql.DB) *SQLiteStore {
	return &SQLiteStore{baseStore{db: db, queries: queries{sqlite: sqlitegen.New(db)}}}
}

// OpenServerStore installs or reopens a Workspace database without managed policy.
func OpenServerStore(ctx context.Context, driver, dsn string) (*ServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	return initializeServerStore(ctx, driver, db, false)
}

func initializeServerStore(ctx context.Context, driver string, db *sql.DB, installed bool) (*ServerStore, error) {
	s := &ServerStore{baseStore: baseStore{db: db, queries: serverQueries(driver, db)}}
	initialize := func(conn schemainit.Conn) error {
		schema, policySchema := mysqlSchema, mysqlPolicySchema
		if driver == "postgres" {
			schema, policySchema = postgresSchema, postgresPolicySchema
		}
		if err := execSchema(ctx, conn, schema); err != nil {
			return err
		}
		q := serverQueries(driver, conn)
		if err := q.seedProvider(ctx); err != nil {
			return err
		}
		if !installed {
			return nil
		}
		if err := execSchema(ctx, conn, policySchema); err != nil {
			return err
		}
		if driver == "mysql" {
			if err := verifyMySQLCreatePolicy(ctx, conn); err != nil {
				return err
			}
			return q.mysql.SeedPolicyFormat(ctx)
		}
		return q.postgres.SeedPolicyFormat(ctx)
	}
	var err error
	if installed {
		err = s.initInstalledSchema(ctx, driver, initialize)
	} else {
		err = schemainit.InitServer(ctx, db, driver, "workspace", workspaceServerSchemaLock, initialize)
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize workspace schema: %w", err), db.Close())
	}
	return s, nil
}

func serverQueries(driver string, db schemainit.Conn) queries {
	if driver == "postgres" {
		return queries{postgres: postgresgen.New(db)}
	}
	return queries{mysql: mysqlgen.New(db)}
}

func (q queries) seedProvider(ctx context.Context) error {
	if q.mysql != nil {
		return q.mysql.SeedProvider(ctx)
	}
	return q.postgres.SeedProvider(ctx)
}

func execSchema(ctx context.Context, conn schemainit.Conn, schema string) error {
	// MySQL deliberately disables multiple statements on a connection.
	for stmt := range strings.SplitSeq(schema, ";") {
		if stmt = strings.TrimSpace(stmt); stmt != "" {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	return nil
}

// SetProvider permanently associates a workspace database with its provider.
func (s *baseStore) SetProvider(ctx context.Context, provider string) error {
	if provider == "" {
		return errors.New("workspace provider name is required")
	}
	if s.sqlite != nil {
		if err := s.sqlite.SeedProvider(ctx, provider); err != nil {
			return err
		}
		current, err := s.sqlite.ReadProvider(ctx)
		if err == nil && current != provider {
			return providerMismatch(current, provider)
		}
		return err
	}
	return s.write(ctx, func(q queries) error {
		if q.mysql != nil {
			return selectProvider(ctx, provider, q.mysql.LockProvider, q.mysql.SetProvider)
		}
		return selectProvider(ctx, provider, q.postgres.LockProvider, q.postgres.SetProvider)
	})
}

// PinProviderOrigin ties installed state to the configured lifecycle origin,
// not its credentials. The versioned value fits the existing provider slot.
func (s *baseStore) PinProviderOrigin(ctx context.Context, kind, origin string) error {
	digest := sha256.Sum256([]byte(origin))
	pin := kind + ":v1:" + base64.RawURLEncoding.EncodeToString(digest[:])
	return s.write(ctx, func(q queries) error {
		switch {
		case q.sqlite != nil:
			if err := q.sqlite.SeedProvider(ctx, ""); err != nil {
				return err
			}
			return pinProviderOrigin(ctx, kind, pin, q.sqlite.ReadProvider, q.sqlite.SetProvider, q.sqlite.CountFirstWorkspace)
		case q.mysql != nil:
			return pinProviderOrigin(ctx, kind, pin, q.mysql.LockProvider, q.mysql.SetProvider, q.mysql.CountFirstWorkspace)
		default:
			return pinProviderOrigin(ctx, kind, pin, q.postgres.LockProvider, q.postgres.SetProvider, q.postgres.CountFirstWorkspace)
		}
	})
}

func pinProviderOrigin(ctx context.Context, kind, pin string, read func(context.Context) (string, error), write func(context.Context, string) error, count func(context.Context) (int64, error)) error {
	current, err := read(ctx)
	switch {
	case err != nil:
		return err
	case current == pin:
		return nil
	case current != "" && current != kind:
		return workspace.ErrProviderMismatch
	}
	// A pending reservation or tombstone still belongs to the old deployment.
	rows, err := count(ctx)
	if err != nil {
		return err
	}
	if rows != 0 {
		return workspace.ErrProviderUnpinned
	}
	return write(ctx, pin)
}

func selectProvider(ctx context.Context, provider string, read func(context.Context) (string, error), write func(context.Context, string) error) error {
	current, err := read(ctx)
	switch {
	case err != nil:
		return err
	case current == provider:
		return nil
	case current != "":
		return providerMismatch(current, provider)
	default:
		return write(ctx, provider)
	}
}

func providerMismatch(current, requested string) error {
	return fmt.Errorf("workspace database belongs to provider %q, not %q; use a separate store", current, requested)
}
