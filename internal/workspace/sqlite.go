package workspace

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	_ "modernc.org/sqlite"
)

const workspaceSchema = `CREATE TABLE IF NOT EXISTS workspaces (
	id TEXT PRIMARY KEY NOT NULL,
	tenant_id TEXT NOT NULL,
	owner_id TEXT NOT NULL,
	operation_id TEXT NOT NULL,
	requested_image TEXT NOT NULL,
	requested_ttl INTEGER NOT NULL,
	image TEXT NOT NULL,
	provider_id TEXT NOT NULL DEFAULT '',
	expires_at TEXT NOT NULL DEFAULT '',
	deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
	UNIQUE (tenant_id, owner_id, operation_id)
);
CREATE TABLE IF NOT EXISTS workspace_attempt_commands (
	workspace_id TEXT NOT NULL,
	attempt_id TEXT NOT NULL,
	handle TEXT NOT NULL DEFAULT '',
	stopping INTEGER NOT NULL DEFAULT 0,
	exited INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (workspace_id, attempt_id)
);
CREATE TABLE IF NOT EXISTS workspace_provider (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	name TEXT NOT NULL
)`

const recordColumns = `id, tenant_id, owner_id, operation_id, requested_image,
	requested_ttl, image, provider_id, expires_at, deleted`

type SQLiteStore struct {
	db *sql.DB
}

func OpenSQLite(ctx context.Context, path string) (*SQLiteStore, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: a workspace database path is required", ErrInvalidArgument)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve workspace database path: %w", err)
	}
	p := filepath.ToSlash(abs)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p // Drive-letter paths need a leading slash in file URIs.
	}
	dsn := url.URL{Scheme: "file", Path: p, RawQuery: "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, fmt.Errorf("open workspace database: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.ExecContext(ctx, workspaceSchema); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize workspace database: %w", err), db.Close())
	}
	return &SQLiteStore{db: db}, nil
}

func (s *SQLiteStore) Close() error { return s.db.Close() }

// SetProvider permanently associates a workspace database (including pending
// reservations) with its provider. Old records predate provider selection.
func (s *SQLiteStore) SetProvider(ctx context.Context, name string) error {
	if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO workspace_provider(id, name)
		VALUES (1, CASE WHEN EXISTS(SELECT 1 FROM workspaces) THEN 'opensandbox' ELSE ? END)`, name); err != nil {
		return err
	}
	var actual string
	if err := s.db.QueryRowContext(ctx, `SELECT name FROM workspace_provider WHERE id=1`).Scan(&actual); err != nil {
		return err
	}
	if actual != name {
		return fmt.Errorf("workspace store belongs to %s, not %s; use a separate store", actual, name)
	}
	return nil
}

func (s *SQLiteStore) FindOperation(ctx context.Context, actor identity.Principal, operationID string) (Record, error) {
	return scanRecord(s.db.QueryRowContext(ctx, `SELECT `+recordColumns+` FROM workspaces
		WHERE tenant_id = ? AND owner_id = ? AND operation_id = ?`, actor.TenantID, actor.SubjectID, operationID))
}

func (s *SQLiteStore) FindWorkspace(ctx context.Context, actor identity.Principal, id string) (Record, error) {
	return scanRecord(s.db.QueryRowContext(ctx, `SELECT `+recordColumns+` FROM workspaces
		WHERE tenant_id = ? AND owner_id = ? AND id = ?`, actor.TenantID, actor.SubjectID, id))
}

func scanRecord(row *sql.Row) (Record, error) {
	var record Record
	var expires string
	err := row.Scan(&record.ID, &record.Owner.TenantID, &record.Owner.SubjectID,
		&record.Request.OperationID, &record.Request.Image, &record.Request.TTL,
		&record.Image, &record.ProviderID, &expires, &record.Deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, ErrNotFound
	}
	if err != nil {
		return Record{}, fmt.Errorf("read workspace record: %w", err)
	}
	record.Owner.Kind = identity.User
	if expires != "" {
		record.ExpiresAt, err = time.Parse(time.RFC3339Nano, expires)
		if err != nil {
			return Record{}, fmt.Errorf("read workspace expiration: %w", err)
		}
	}
	return record, nil
}

func (s *SQLiteStore) Reserve(ctx context.Context, record Record) (bool, error) {
	result, err := s.db.ExecContext(ctx, `INSERT INTO workspaces
		(id, tenant_id, owner_id, operation_id, requested_image, requested_ttl, image)
		VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (tenant_id, owner_id, operation_id) DO NOTHING`,
		record.ID, record.Owner.TenantID, record.Owner.SubjectID, record.Request.OperationID,
		record.Request.Image, record.Request.TTL, record.Image)
	if err != nil {
		return false, fmt.Errorf("reserve workspace creation: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count workspace reservations: %w", err)
	}
	return n == 1, nil
}

func (s *SQLiteStore) ReleaseReservation(ctx context.Context, id string) error {
	err := s.db.QueryRowContext(ctx, `DELETE FROM workspaces
		WHERE id = ? AND provider_id = '' AND deleted = 0 RETURNING id`, id).Scan(&id)
	if err != nil {
		return fmt.Errorf("release workspace create reservation: %w", err)
	}
	return nil
}

func (s *SQLiteStore) Bind(ctx context.Context, id string, runtime Runtime) (time.Time, error) {
	// A lost response can race the original caller. Both can bind the same
	// sandbox, but neither can change the other caller's expiration or ID.
	var expires string
	err := s.db.QueryRowContext(ctx, `UPDATE workspaces
		SET provider_id = ?, expires_at = CASE WHEN provider_id = '' THEN ? ELSE expires_at END
		WHERE id = ? AND (provider_id = '' OR provider_id = ?) AND deleted = 0
		RETURNING expires_at`, runtime.ID, runtime.ExpiresAt.UTC().Format(time.RFC3339Nano), id, runtime.ID).Scan(&expires)
	if err != nil {
		return time.Time{}, fmt.Errorf("bind workspace to provider sandbox: %w", err)
	}
	return time.Parse(time.RFC3339Nano, expires)
}

func (s *SQLiteStore) MarkDeleted(ctx context.Context, id string) error {
	if _, err := s.db.ExecContext(ctx, `UPDATE workspaces SET deleted = 1 WHERE id = ?`, id); err != nil {
		return fmt.Errorf("record workspace deletion: %w", err)
	}
	return nil
}

func (s *SQLiteStore) ReserveCommand(ctx context.Context, workspaceID, attemptID string) (bool, error) {
	result, err := s.db.ExecContext(ctx, `INSERT INTO workspace_attempt_commands (workspace_id, attempt_id) VALUES (?, ?) ON CONFLICT DO NOTHING`, workspaceID, attemptID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

func (s *SQLiteStore) BindCommand(ctx context.Context, workspaceID, attemptID, handle string) (bool, error) {
	var stopping bool
	err := s.db.QueryRowContext(ctx, `UPDATE workspace_attempt_commands SET handle = ?
		WHERE workspace_id = ? AND attempt_id = ? AND handle = '' RETURNING stopping`, handle, workspaceID, attemptID).Scan(&stopping)
	return stopping, err
}

func (s *SQLiteStore) StopCommand(ctx context.Context, workspaceID, attemptID string) (string, bool, error) {
	// A stop that wins the race against launch is a permanent no-start fence.
	var handle string
	var exited bool
	err := s.db.QueryRowContext(ctx, `INSERT INTO workspace_attempt_commands (workspace_id, attempt_id, stopping, exited)
		VALUES (?, ?, 1, 1) ON CONFLICT (workspace_id, attempt_id) DO UPDATE SET stopping = 1
		RETURNING handle, exited`, workspaceID, attemptID).Scan(&handle, &exited)
	return handle, exited, err
}

func (s *SQLiteStore) CommandExited(ctx context.Context, workspaceID, attemptID string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE workspace_attempt_commands SET exited = 1 WHERE workspace_id = ? AND attempt_id = ?`, workspaceID, attemptID)
	return err
}
