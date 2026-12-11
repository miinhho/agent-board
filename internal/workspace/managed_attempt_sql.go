package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

const managedAttemptTable = "workspace_managed_attempts_v1"

const (
	readManagedAttemptSQL = `SELECT binding, state, admission_reason, connector_id, resource_id, handle
		FROM ` + managedAttemptTable + ` WHERE attempt_key = ?`
	readManagedAttemptResourceSQL = `SELECT provider_id, expires_at FROM workspaces
		WHERE id = ? AND namespace = ? AND owner_id = ? AND NOT deleted`
	insertManagedAttemptSQL = `INSERT INTO ` + managedAttemptTable + `
		(attempt_key, command_key, binding, connector_id, resource_id, state, admission_reason)
		VALUES (?, ?, ?, ?, ?, 'prepared', '')`
	updateManagedAttemptSQL = `UPDATE ` + managedAttemptTable + `
		SET state = ?, admission_reason = ?, handle = ? WHERE attempt_key = ?`
)

type managedAttemptQueries struct {
	read, lock, resource, insert, update string
}

var sqliteManagedAttemptQueries = managedAttemptQueries{
	read: readManagedAttemptSQL, lock: readManagedAttemptSQL, resource: readManagedAttemptResourceSQL,
	insert: insertManagedAttemptSQL + ` ON CONFLICT DO NOTHING`, update: updateManagedAttemptSQL,
}

var serverManagedAttemptQueries = func() [2]managedAttemptQueries {
	read := serverSQL(readManagedAttemptSQL)
	lock := serverSQL(readManagedAttemptSQL + ` FOR UPDATE`)
	resource := serverSQL(readManagedAttemptResourceSQL + ` FOR UPDATE`)
	insert := serverInsert(insertManagedAttemptSQL, ` ON DUPLICATE KEY UPDATE attempt_key = attempt_key`, ` ON CONFLICT DO NOTHING`)
	update := serverSQL(updateManagedAttemptSQL)
	var queries [2]managedAttemptQueries
	for i := range queries {
		queries[i] = managedAttemptQueries{read: read[i], lock: lock[i], resource: resource[i], insert: insert[i], update: update[i]}
	}
	return queries
}()

// ManagedAttemptStore uses its Workspace store's existing pool; close that
// store, not this view. Provisioning this view does not activate a receiver.
type ManagedAttemptStore struct {
	db      *sql.DB
	queries *managedAttemptQueries
	server  bool
	now     func() time.Time
}

// OpenManagedAttempts provisions managed attempt storage without altering the
// legacy command table. Deployment must fence old writers before using it.
func (s *SQLiteStore) OpenManagedAttempts(ctx context.Context) (*ManagedAttemptStore, error) {
	store := &ManagedAttemptStore{db: s.db, queries: &sqliteManagedAttemptQueries, now: time.Now}
	if err := store.write(ctx, func(tx *sql.Tx) error {
		return installManagedAttempts(ctx, tx, "BLOB", "BLOB", "")
	}); err != nil {
		return nil, err
	}
	return store, nil
}

// OpenManagedAttempts shares the server role's existing schema lock and pool.
// It does not change Workspace creation policy or activate the cleanup lane.
func (s *ServerStore) OpenManagedAttempts(ctx context.Context) (*ManagedAttemptStore, error) {
	var err error
	if s.dialect == postgres {
		err = s.transaction(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, workspaceServerSchemaLock); err != nil {
				return err
			}
			return installManagedAttempts(ctx, tx, "BYTEA", "BYTEA", "")
		})
	} else {
		err = schemainit.InitServer(ctx, s.db, "mysql", "workspace", workspaceServerSchemaLock, func(conn schemainit.Conn) error {
			if err := installManagedAttempts(ctx, conn, "BINARY(32)", "LONGBLOB", " ENGINE=InnoDB"); err != nil {
				return err
			}
			var engine string
			if err := conn.QueryRowContext(ctx, `SELECT engine FROM information_schema.tables
				WHERE table_schema = DATABASE() AND table_name = ?`, managedAttemptTable).Scan(&engine); err != nil {
				return err
			}
			if engine != "InnoDB" {
				return errors.New("workspace managed attempt fencing requires InnoDB")
			}
			return nil
		})
	}
	if err != nil {
		return nil, err
	}
	return &ManagedAttemptStore{db: s.db, queries: &serverManagedAttemptQueries[s.dialect], server: true, now: time.Now}, nil
}

func installManagedAttempts(ctx context.Context, conn schemainit.Conn, key, blob, suffix string) error {
	// This format is a single atomic DDL object. Keep it separate from the
	// legacy table: a stop must never create a binding or adopt a legacy row.
	_, err := conn.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS `+managedAttemptTable+` (
		attempt_key `+key+` NOT NULL PRIMARY KEY,
		command_key `+key+` NOT NULL UNIQUE,
		binding `+blob+` NOT NULL,
		connector_id `+blob+` NOT NULL,
		resource_id `+blob+` NOT NULL,
		handle `+blob+`,
		state VARCHAR(32) NOT NULL CHECK (state IN ('prepared', 'submit_reserved', 'sealed_no_submit',
			'stopped_before_submit', 'stop_pending', 'exit_confirmed')),
		admission_reason VARCHAR(32) NOT NULL,
		CHECK ((state = 'sealed_no_submit' AND admission_reason IN ('admission_denied', 'admission_unavailable'))
			OR (state <> 'sealed_no_submit' AND admission_reason = '')),
		CHECK (handle IS NULL OR state IN ('submit_reserved', 'stop_pending', 'exit_confirmed')),
		CHECK (state <> 'exit_confirmed' OR handle IS NOT NULL)
	)`+suffix)
	return err
}

type attemptBindingKey struct {
	attempt [sha256.Size]byte
	payload []byte
}

func managedBindingKey(binding ManagedAttemptBinding) (attemptBindingKey, error) {
	if !binding.valid() {
		return attemptBindingKey{}, ErrInvalidArgument
	}
	payload, err := json.Marshal(binding)
	if err != nil {
		return attemptBindingKey{}, err
	}
	return attemptBindingKey{attempt: sha256.Sum256([]byte(binding.AttemptID)), payload: payload}, nil
}

func readManagedAttempt(row *sql.Row, key attemptBindingKey) (ManagedAttemptEvidence, error) {
	var evidence ManagedAttemptEvidence
	var binding, handle []byte
	err := row.Scan(&binding, &evidence.State, &evidence.AdmissionReason, &evidence.ProviderCommand.ConnectorID,
		&evidence.ProviderCommand.ResourceID, &handle)
	if errors.Is(err, sql.ErrNoRows) {
		return ManagedAttemptEvidence{}, nil
	}
	if err != nil {
		return ManagedAttemptEvidence{}, err
	}
	if !bytes.Equal(binding, key.payload) {
		return ManagedAttemptEvidence{}, ErrManagedAttemptConflict
	}
	evidence.ProviderCommand.Handle = string(handle)
	return evidence, nil
}

func (s *ManagedAttemptStore) activeResource(ctx context.Context, tx *sql.Tx, binding ManagedAttemptBinding) (string, error) {
	var id, namespace, owner any = binding.WorkspaceID, binding.Owner.Namespace, binding.Owner.SubjectID
	if s.server {
		id, namespace, owner = []byte(binding.WorkspaceID), []byte(binding.Owner.Namespace), []byte(binding.Owner.SubjectID)
	}
	var resource, expiry string
	err := tx.QueryRowContext(ctx, s.queries.resource, id, namespace, owner).Scan(&resource, &expiry)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if resource == "" || expiry == "" {
		return "", nil
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, expiry)
	if err != nil {
		return "", fmt.Errorf("read Workspace expiry: %w", err)
	}
	// Read the role's clock after locking the Workspace row so a wait cannot
	// carry forward an expired lease as permission to start a command.
	if !s.now().Before(expiresAt) {
		return "", nil
	}
	return resource, nil
}

// Prepare records the verified binding and the active Workspace-owned provider
// resource. ConnectorID comes from trusted Workspace deployment wiring.
func (s *ManagedAttemptStore) Prepare(ctx context.Context, binding ManagedAttemptBinding, connectorID string) (ManagedAttemptEvidence, error) {
	key, err := managedBindingKey(binding)
	if err != nil {
		return ManagedAttemptEvidence{}, err
	}
	if !managedAttemptID(connectorID) {
		return ManagedAttemptEvidence{}, ErrInvalidArgument
	}
	var evidence ManagedAttemptEvidence
	err = s.write(ctx, func(tx *sql.Tx) error {
		current, err := readManagedAttempt(tx.QueryRowContext(ctx, s.queries.lock, key.attempt[:]), key)
		if err != nil {
			return err
		}
		var resource string
		if current.State == ManagedAttemptUnknown || current.State == ManagedAttemptPrepared {
			resource, err = s.activeResource(ctx, tx, binding)
			if err != nil {
				return err
			}
			if resource == "" {
				return ErrNotFound
			}
		}
		if current.State == ManagedAttemptUnknown {
			command := sha256.Sum256([]byte(binding.CommandID))
			if _, err := tx.ExecContext(ctx, s.queries.insert, key.attempt[:], command[:], key.payload, []byte(connectorID), []byte(resource)); err != nil {
				return err
			}
			current, err = readManagedAttempt(tx.QueryRowContext(ctx, s.queries.lock, key.attempt[:]), key)
			if err != nil {
				return err
			}
			if current.State == ManagedAttemptUnknown {
				return ErrManagedAttemptConflict // CommandID is already bound to another attempt.
			}
		}
		if current.ProviderCommand.ConnectorID != connectorID || resource != "" && current.ProviderCommand.ResourceID != resource {
			return ErrManagedAttemptConflict
		}
		evidence = current
		return nil
	})
	if err != nil {
		return ManagedAttemptEvidence{}, err
	}
	return evidence, nil
}

func (s *ManagedAttemptStore) change(ctx context.Context, binding ManagedAttemptBinding, transition func(*ManagedAttemptEvidence) error) (ManagedAttemptEvidence, error) {
	key, err := managedBindingKey(binding)
	if err != nil {
		return ManagedAttemptEvidence{}, err
	}
	var evidence ManagedAttemptEvidence
	err = s.write(ctx, func(tx *sql.Tx) error {
		current, err := readManagedAttempt(tx.QueryRowContext(ctx, s.queries.lock, key.attempt[:]), key)
		if err != nil || current.State == ManagedAttemptUnknown {
			return err
		}
		evidence = current
		if err := transition(&evidence); err != nil {
			return err
		}
		if evidence == current {
			return nil
		}
		if current.State == ManagedAttemptPrepared && evidence.State == ManagedAttemptReserved {
			resource, err := s.activeResource(ctx, tx, binding)
			if err != nil {
				return err
			}
			switch {
			case resource == "":
				evidence.State = ManagedAttemptNoStart
			case resource != current.ProviderCommand.ResourceID:
				return ErrManagedAttemptConflict
			}
		}
		var handle []byte
		if evidence.ProviderCommand.Handle != "" {
			handle = []byte(evidence.ProviderCommand.Handle)
		}
		_, err = tx.ExecContext(ctx, s.queries.update, evidence.State, evidence.AdmissionReason, handle, key.attempt[:])
		return err
	})
	if err != nil {
		return ManagedAttemptEvidence{}, err
	}
	return evidence, nil
}

func (s *ManagedAttemptStore) write(ctx context.Context, fn func(*sql.Tx) error) error {
	var opts *sql.TxOptions
	if s.server {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	// SQLite's existing Workspace pool uses BEGIN IMMEDIATE. Server stores
	// lock the exact attempt row in the transition transaction instead.
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
