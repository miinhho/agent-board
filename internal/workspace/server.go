package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

// ServerStore owns a MySQL or PostgreSQL connection pool for Workspace.
type ServerStore struct {
	db      *sql.DB
	dialect int
}

const (
	mySQL = iota
	postgres
)

// Placeholders in these static statements are bound once, not per request.
func serverSQL(q string) [2]string {
	parts := strings.Split(q, "?")
	var pg strings.Builder
	pg.WriteString(parts[0])
	for i, part := range parts[1:] {
		pg.WriteByte('$')
		pg.WriteString(strconv.Itoa(i + 1))
		pg.WriteString(part)
	}
	return [2]string{q, pg.String()}
}

func serverInsert(q, mysqlSuffix, pgSuffix string) [2]string {
	queries := serverSQL(q)
	queries[mySQL] += mysqlSuffix
	queries[postgres] += pgSuffix
	return queries
}

func OpenServerStore(ctx context.Context, driver, dsn string) (*ServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	s := &ServerStore{db: db}
	if driver == "postgres" {
		s.dialect = postgres
	}
	if err := s.migrate(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize workspace schema: %w", err), db.Close())
	}
	return s, nil
}

func (s *ServerStore) Close() error { return s.db.Close() }

func (s *ServerStore) transaction(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *ServerStore) migrate(ctx context.Context) error {
	// Workspace IDs are generated internally. Unbounded user-supplied keys
	// need fixed-width indexes, and identity comparisons must be byte-exact.
	id, text, hash, blob, engine := "VARBINARY(255)", "LONGBLOB", "BINARY(32)", "LONGBLOB", " ENGINE=InnoDB"
	if s.dialect == postgres {
		id, text, hash, blob, engine = "BYTEA", `TEXT COLLATE "C"`, "BYTEA", "BYTEA", ""
	}
	stmts := [...]string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS workspaces (
			id %[1]s PRIMARY KEY, operation_key %[3]s NOT NULL UNIQUE,
			tenant_id %[5]s NOT NULL, owner_id %[5]s NOT NULL, operation_id %[2]s NOT NULL,
			requested_image %[2]s NOT NULL, requested_ttl BIGINT NOT NULL, image %[2]s NOT NULL,
			provider_id %[5]s NOT NULL, expires_at VARCHAR(40) NOT NULL DEFAULT '',
			deleted BOOLEAN NOT NULL DEFAULT FALSE)%[4]s`, id, text, hash, engine, blob),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS workspace_attempt_commands (
			workspace_id %s NOT NULL, attempt_key %s NOT NULL, handle %s NOT NULL,
			stopping BOOLEAN NOT NULL DEFAULT FALSE, exited BOOLEAN NOT NULL DEFAULT FALSE,
			PRIMARY KEY (workspace_id, attempt_key))%s`, id, hash, blob, engine),
		`CREATE TABLE IF NOT EXISTS workspace_provider (
			slot SMALLINT PRIMARY KEY CHECK (slot = 1), name VARCHAR(64) NOT NULL)` + engine,
		`INSERT INTO workspace_provider (slot, name) VALUES (1, '') ` + [2]string{
			`ON DUPLICATE KEY UPDATE slot = 1`, `ON CONFLICT (slot) DO NOTHING`,
		}[s.dialect],
	}
	run := func(conn interface {
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}) error {
		for _, stmt := range stmts {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		return nil
	}
	if s.dialect == mySQL {
		// InnoDB DDL takes metadata locks and commits each statement.
		return run(s.db)
	}
	return s.transaction(ctx, func(tx *sql.Tx) error {
		// Concurrent first opens can otherwise race PostgreSQL's catalog inserts
		// even for CREATE TABLE IF NOT EXISTS. Release on commit or rollback.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext('agent-board.workspace.schema'))`); err != nil {
			return err
		}
		return run(tx)
	})
}

var setProviderSQL = serverSQL(`UPDATE workspace_provider SET name = ? WHERE slot = 1`)

// SetProvider pins the provider namespace before a service starts. Reservations
// in an unmarked database may refer to OpenSandbox even without a bound ID.
func (s *ServerStore) SetProvider(ctx context.Context, provider string) error {
	if provider == "" {
		return errors.New("workspace provider name is required")
	}
	return s.transaction(ctx, func(tx *sql.Tx) error {
		var current string
		if err := tx.QueryRowContext(ctx, `SELECT name FROM workspace_provider WHERE slot = 1 FOR UPDATE`).Scan(&current); err != nil {
			return err
		}
		if current == provider {
			return nil
		}
		if current == "" && provider != "opensandbox" {
			var occupied bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM workspaces)`).Scan(&occupied); err != nil {
				return err
			}
			if occupied {
				current = "opensandbox"
			}
		}
		if current != "" {
			return fmt.Errorf("workspace database belongs to provider %q, not %q", current, provider)
		}
		_, err := tx.ExecContext(ctx, setProviderSQL[s.dialect], provider)
		return err
	})
}

// Frame the variable-length fields: e.g. ("ab", "c") is not ("a", "bc").
func operationKey(actor identity.Principal, operationID string) [32]byte {
	h := sha256.New()
	var length [8]byte
	for _, value := range [...]string{actor.TenantID, actor.SubjectID, operationID} {
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		h.Write(length[:])
		h.Write([]byte(value))
	}
	var key [32]byte
	h.Sum(key[:0])
	return key
}

var (
	findOperationSQL = serverSQL(`SELECT ` + recordColumns + ` FROM workspaces
		WHERE operation_key = ? AND tenant_id = ? AND owner_id = ? AND operation_id = ?`)
	findWorkspaceSQL = serverSQL(`SELECT ` + recordColumns + ` FROM workspaces
		WHERE id = ? AND tenant_id = ? AND owner_id = ?`)
	reserveSQL = serverInsert(`INSERT INTO workspaces
		(id, operation_key, tenant_id, owner_id, operation_id, requested_image, requested_ttl, image, provider_id)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, '')`, "", ` ON CONFLICT (operation_key) DO NOTHING`)
	releaseSQL     = serverSQL(`DELETE FROM workspaces WHERE id = ? AND provider_id = '' AND NOT deleted`)
	lockBindingSQL = serverSQL(`SELECT provider_id, expires_at FROM workspaces WHERE id = ? AND NOT deleted FOR UPDATE`)
	bindSQL        = serverSQL(`UPDATE workspaces SET provider_id = ?, expires_at = ? WHERE id = ?`)
	deleteSQL      = serverSQL(`UPDATE workspaces SET deleted = TRUE WHERE id = ?`)
)

func (s *ServerStore) FindOperation(ctx context.Context, actor identity.Principal, operationID string) (Record, error) {
	key := operationKey(actor, operationID)
	return scanRecord(s.db.QueryRowContext(ctx, findOperationSQL[s.dialect], key[:], []byte(actor.TenantID), []byte(actor.SubjectID), operationID))
}

func (s *ServerStore) FindWorkspace(ctx context.Context, actor identity.Principal, id string) (Record, error) {
	return scanRecord(s.db.QueryRowContext(ctx, findWorkspaceSQL[s.dialect], []byte(id), []byte(actor.TenantID), []byte(actor.SubjectID)))
}

func mysqlDuplicate(err error) bool {
	var duplicate *mysql.MySQLError
	return errors.As(err, &duplicate) && duplicate.Number == 1062
}

func (s *ServerStore) Reserve(ctx context.Context, record Record) (bool, error) {
	key := operationKey(record.Owner, record.Request.OperationID)
	id := []byte(record.ID)
	result, err := s.db.ExecContext(ctx, reserveSQL[s.dialect], id, key[:], []byte(record.Owner.TenantID), []byte(record.Owner.SubjectID),
		record.Request.OperationID, record.Request.Image, record.Request.TTL, record.Image)
	if mysqlDuplicate(err) {
		// Do not quietly retry a workspace ID collision as an operation replay.
		var existing []byte
		readErr := s.db.QueryRowContext(ctx, `SELECT operation_key FROM workspaces WHERE id = ?`, id).Scan(&existing)
		switch {
		case errors.Is(readErr, sql.ErrNoRows), readErr == nil && bytes.Equal(key[:], existing):
			return false, nil
		case readErr != nil:
			return false, readErr
		}
	}
	if err != nil {
		return false, fmt.Errorf("reserve workspace creation: %w", err)
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

func (s *ServerStore) ReleaseReservation(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, releaseSQL[s.dialect], []byte(id))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		return sql.ErrNoRows
	}
	return err
}

func (s *ServerStore) Bind(ctx context.Context, id string, runtime Runtime) (time.Time, error) {
	var expiry time.Time
	workspaceID := []byte(id)
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		var bound, expires string
		if err := tx.QueryRowContext(ctx, lockBindingSQL[s.dialect], workspaceID).Scan(&bound, &expires); err != nil {
			return err
		}
		if bound == "" {
			expiry = runtime.ExpiresAt.UTC()
			_, err := tx.ExecContext(ctx, bindSQL[s.dialect], []byte(runtime.ID), expiry.Format(time.RFC3339Nano), workspaceID)
			return err
		}
		if bound != runtime.ID {
			return sql.ErrNoRows
		}
		var err error
		expiry, err = time.Parse(time.RFC3339Nano, expires)
		return err
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("bind workspace to provider sandbox: %w", err)
	}
	return expiry, nil
}

func (s *ServerStore) MarkDeleted(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, deleteSQL[s.dialect], []byte(id))
	return err
}

var (
	reserveCommandSQL = serverInsert(`INSERT INTO workspace_attempt_commands (workspace_id, attempt_key, handle) VALUES (?, ?, '')`,
		"", ` ON CONFLICT (workspace_id, attempt_key) DO NOTHING`)
	bindCommandSQL = serverSQL(`UPDATE workspace_attempt_commands SET handle = ?
		WHERE workspace_id = ? AND attempt_key = ? AND handle = '' AND NOT exited`)
	stoppingSQL    = serverSQL(`SELECT stopping FROM workspace_attempt_commands WHERE workspace_id = ? AND attempt_key = ?`)
	stopCommandSQL = serverInsert(`INSERT INTO workspace_attempt_commands (workspace_id, attempt_key, handle, stopping, exited)
		VALUES (?, ?, '', TRUE, TRUE)`, ` ON DUPLICATE KEY UPDATE stopping = TRUE`,
		` ON CONFLICT (workspace_id, attempt_key) DO UPDATE SET stopping = TRUE`)
	evidenceSQL = serverSQL(`SELECT handle, exited FROM workspace_attempt_commands WHERE workspace_id = ? AND attempt_key = ?`)
	exitedSQL   = serverSQL(`UPDATE workspace_attempt_commands SET exited = TRUE WHERE workspace_id = ? AND attempt_key = ?`)
)

func (s *ServerStore) ReserveCommand(ctx context.Context, workspaceID, attemptID string) (bool, error) {
	key := sha256.Sum256([]byte(attemptID))
	result, err := s.db.ExecContext(ctx, reserveCommandSQL[s.dialect], []byte(workspaceID), key[:])
	if mysqlDuplicate(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

func (s *ServerStore) BindCommand(ctx context.Context, workspaceID, attemptID, handle string) (bool, error) {
	key := sha256.Sum256([]byte(attemptID))
	id := []byte(workspaceID)
	var stopping bool
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, bindCommandSQL[s.dialect], []byte(handle), id, key[:])
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return sql.ErrNoRows
		}
		return tx.QueryRowContext(ctx, stoppingSQL[s.dialect], id, key[:]).Scan(&stopping)
	})
	return stopping, err
}

func (s *ServerStore) StopCommand(ctx context.Context, workspaceID, attemptID string) (string, bool, error) {
	key := sha256.Sum256([]byte(attemptID))
	id := []byte(workspaceID)
	var handle string
	var exited bool
	err := s.transaction(ctx, func(tx *sql.Tx) error {
		// Only insertion proves no-start. On conflict, retain the original
		// handle and exit evidence, even if no handle has arrived yet.
		if _, err := tx.ExecContext(ctx, stopCommandSQL[s.dialect], id, key[:]); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, evidenceSQL[s.dialect], id, key[:]).Scan(&handle, &exited)
	})
	if err != nil {
		return "", false, err
	}
	return handle, exited, nil
}

func (s *ServerStore) CommandExited(ctx context.Context, workspaceID, attemptID string) error {
	key := sha256.Sum256([]byte(attemptID))
	_, err := s.db.ExecContext(ctx, exitedSQL[s.dialect], []byte(workspaceID), key[:])
	return err
}
