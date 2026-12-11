package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/sqlitegen"
)

//go:embed sql/sqlite/schema/003_managed_attempts.sql
var sqliteAttemptSchema string

//go:embed sql/mysql/schema/003_managed_attempts.sql
var mysqlAttemptSchema string

//go:embed sql/postgres/schema/003_managed_attempts.sql
var postgresAttemptSchema string

// ManagedAttemptStore uses its Workspace store's existing pool; close that
// store, not this view. Provisioning this view does not activate a receiver.
type ManagedAttemptStore struct {
	workspace.ManagedAttemptLifecycle
	base *baseStore
	now  func() time.Time
}

var _ workspace.ManagedAttemptStore = (*ManagedAttemptStore)(nil)

// OpenManagedAttempts provisions the managed lane separately from the
// original command table. Deployment must fence old writers before using it.
func (s *baseStore) OpenManagedAttempts(ctx context.Context) (*ManagedAttemptStore, error) {
	var err error
	switch {
	case s.sqlite != nil:
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, sqliteAttemptSchema); err != nil {
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			return nil, err
		}
	case s.mysql != nil:
		err = schemainit.InitServer(ctx, s.db, "mysql", "workspace", workspaceServerSchemaLock, func(conn schemainit.Conn) error {
			if _, err := conn.ExecContext(ctx, mysqlAttemptSchema); err != nil {
				return err
			}
			var engine string
			if err := conn.QueryRowContext(ctx, `SELECT engine FROM information_schema.tables
				WHERE table_schema = DATABASE() AND table_name = 'workspace_managed_attempts_v1'`).Scan(&engine); err != nil {
				return err
			}
			if engine != "InnoDB" {
				return errors.New("workspace managed attempt fencing requires InnoDB")
			}
			return nil
		})
	default:
		tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			return nil, err
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, workspaceServerSchemaLock); err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx, postgresAttemptSchema); err != nil {
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			return nil, err
		}
	}
	if err != nil {
		return nil, err
	}
	store := &ManagedAttemptStore{base: s, now: time.Now}
	store.ManagedAttemptLifecycle = workspace.NewManagedAttemptLifecycle(store.change)
	return store, nil
}

type attemptBindingKey struct {
	attempt [sha256.Size]byte
	payload []byte
}

func managedBindingKey(binding workspace.ManagedAttemptBinding) (attemptBindingKey, error) {
	if !binding.Valid() {
		return attemptBindingKey{}, workspace.ErrInvalidArgument
	}
	payload, err := json.Marshal(binding)
	if err != nil {
		return attemptBindingKey{}, err
	}
	return attemptBindingKey{attempt: sha256.Sum256([]byte(binding.AttemptID)), payload: payload}, nil
}

// Read returns evidence for the exact binding without registering a command.
func (s *ManagedAttemptStore) Read(ctx context.Context, binding workspace.ManagedAttemptBinding) (workspace.ManagedAttemptEvidence, error) {
	key, err := managedBindingKey(binding)
	if err != nil {
		return workspace.ManagedAttemptEvidence{}, err
	}
	return s.base.readManagedAttempt(ctx, key, false)
}

func (q queries) readManagedAttempt(ctx context.Context, key attemptBindingKey, lock bool) (workspace.ManagedAttemptEvidence, error) {
	var row sqlitegen.ReadManagedAttemptRow
	var err error
	switch {
	case q.sqlite != nil:
		row, err = q.sqlite.ReadManagedAttempt(ctx, key.attempt[:])
	case q.mysql != nil && lock:
		r, readErr := q.mysql.LockManagedAttempt(ctx, key.attempt[:])
		row, err = sqlitegen.ReadManagedAttemptRow(r), readErr
	case q.mysql != nil:
		r, readErr := q.mysql.ReadManagedAttempt(ctx, key.attempt[:])
		row, err = sqlitegen.ReadManagedAttemptRow(r), readErr
	case lock:
		r, readErr := q.postgres.LockManagedAttempt(ctx, key.attempt[:])
		row, err = sqlitegen.ReadManagedAttemptRow(r), readErr
	default:
		r, readErr := q.postgres.ReadManagedAttempt(ctx, key.attempt[:])
		row, err = sqlitegen.ReadManagedAttemptRow(r), readErr
	}
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.ManagedAttemptEvidence{}, nil
	}
	if err != nil {
		return workspace.ManagedAttemptEvidence{}, err
	}
	if !bytes.Equal(row.Binding, key.payload) {
		return workspace.ManagedAttemptEvidence{}, workspace.ErrManagedAttemptConflict
	}
	return workspace.ManagedAttemptEvidence{
		State: workspace.ManagedAttemptState(row.State), AdmissionReason: workspace.ManagedAdmissionRejection(row.AdmissionReason),
		ProviderCommand: workspace.ManagedProviderCommand{ConnectorID: string(row.ConnectorID), ResourceID: string(row.ResourceID), Handle: string(row.Handle)},
	}, nil
}

func (s *ManagedAttemptStore) activeResource(ctx context.Context, q queries, binding workspace.ManagedAttemptBinding) (string, error) {
	resource, expiry, err := q.readActiveResource(ctx, binding)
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
	// A wait to lock the Workspace must not carry forward an expired lease.
	if !s.now().Before(expiresAt) {
		return "", nil
	}
	return resource, nil
}

func (q queries) readActiveResource(ctx context.Context, binding workspace.ManagedAttemptBinding) (string, string, error) {
	if q.sqlite != nil {
		r, err := q.sqlite.ReadActiveResource(ctx, sqlitegen.ReadActiveResourceParams{ID: binding.WorkspaceID, Namespace: binding.Owner.Namespace, OwnerID: binding.Owner.SubjectID})
		return r.ProviderID, r.ExpiresAt, err
	}
	p := mysqlgen.ReadActiveResourceParams{ID: []byte(binding.WorkspaceID), Namespace: []byte(binding.Owner.Namespace), OwnerID: []byte(binding.Owner.SubjectID)}
	if q.mysql != nil {
		r, err := q.mysql.ReadActiveResource(ctx, p)
		return string(r.ProviderID), r.ExpiresAt, err
	}
	r, err := q.postgres.ReadActiveResource(ctx, postgresgen.ReadActiveResourceParams(p))
	return string(r.ProviderID), r.ExpiresAt, err
}

// Prepare records the verified binding and active Workspace-owned provider
// resource. ConnectorID comes from trusted Workspace deployment wiring.
func (s *ManagedAttemptStore) Prepare(ctx context.Context, binding workspace.ManagedAttemptBinding, connectorID string) (workspace.ManagedAttemptEvidence, error) {
	key, err := managedBindingKey(binding)
	if err != nil {
		return workspace.ManagedAttemptEvidence{}, err
	}
	if !workspace.ValidManagedAttemptID(connectorID) {
		return workspace.ManagedAttemptEvidence{}, workspace.ErrInvalidArgument
	}
	var evidence workspace.ManagedAttemptEvidence
	err = s.base.write(ctx, func(q queries) error {
		current, err := q.readManagedAttempt(ctx, key, true)
		if err != nil {
			return err
		}
		var resource string
		if current.State == workspace.ManagedAttemptUnknown || current.State == workspace.ManagedAttemptPrepared {
			resource, err = s.activeResource(ctx, q, binding)
			if err != nil {
				return err
			}
			if resource == "" {
				return workspace.ErrNotFound
			}
		}
		if current.State == workspace.ManagedAttemptUnknown {
			command := sha256.Sum256([]byte(binding.CommandID))
			p := sqlitegen.InsertManagedAttemptParams{AttemptKey: key.attempt[:], CommandKey: command[:], Binding: key.payload,
				ConnectorID: []byte(connectorID), ResourceID: []byte(resource)}
			if err := q.insertManagedAttempt(ctx, p); err != nil {
				return err
			}
			current, err = q.readManagedAttempt(ctx, key, true)
			if err != nil {
				return err
			}
			if current.State == workspace.ManagedAttemptUnknown {
				return workspace.ErrManagedAttemptConflict // CommandID belongs to another attempt.
			}
		}
		if current.ProviderCommand.ConnectorID != connectorID || resource != "" && current.ProviderCommand.ResourceID != resource {
			return workspace.ErrManagedAttemptConflict
		}
		evidence = current
		return nil
	})
	if err != nil {
		return workspace.ManagedAttemptEvidence{}, err
	}
	return evidence, nil
}

func (q queries) insertManagedAttempt(ctx context.Context, p sqlitegen.InsertManagedAttemptParams) error {
	switch {
	case q.sqlite != nil:
		return q.sqlite.InsertManagedAttempt(ctx, p)
	case q.mysql != nil:
		return q.mysql.InsertManagedAttempt(ctx, mysqlgen.InsertManagedAttemptParams(p))
	default:
		return q.postgres.InsertManagedAttempt(ctx, postgresgen.InsertManagedAttemptParams(p))
	}
}

func (s *ManagedAttemptStore) change(ctx context.Context, binding workspace.ManagedAttemptBinding, transition func(*workspace.ManagedAttemptEvidence) error) (workspace.ManagedAttemptEvidence, error) {
	key, err := managedBindingKey(binding)
	if err != nil {
		return workspace.ManagedAttemptEvidence{}, err
	}
	var evidence workspace.ManagedAttemptEvidence
	err = s.base.write(ctx, func(q queries) error {
		current, err := q.readManagedAttempt(ctx, key, true)
		if err != nil || current.State == workspace.ManagedAttemptUnknown {
			return err
		}
		evidence = current
		if err := transition(&evidence); err != nil {
			return err
		}
		if evidence == current {
			return nil
		}
		if current.State == workspace.ManagedAttemptPrepared && evidence.State == workspace.ManagedAttemptReserved {
			resource, err := s.activeResource(ctx, q, binding)
			if err != nil {
				return err
			}
			switch {
			case resource == "":
				evidence.State = workspace.ManagedAttemptNoStart
			case resource != current.ProviderCommand.ResourceID:
				return workspace.ErrManagedAttemptConflict
			}
		}
		var handle []byte
		if evidence.ProviderCommand.Handle != "" {
			handle = []byte(evidence.ProviderCommand.Handle)
		}
		return q.updateManagedAttempt(ctx, sqlitegen.UpdateManagedAttemptParams{State: string(evidence.State), AdmissionReason: string(evidence.AdmissionReason), Handle: handle, AttemptKey: key.attempt[:]})
	})
	if err != nil {
		return workspace.ManagedAttemptEvidence{}, err
	}
	return evidence, nil
}

func (q queries) updateManagedAttempt(ctx context.Context, p sqlitegen.UpdateManagedAttemptParams) error {
	switch {
	case q.sqlite != nil:
		return q.sqlite.UpdateManagedAttempt(ctx, p)
	case q.mysql != nil:
		return q.mysql.UpdateManagedAttempt(ctx, mysqlgen.UpdateManagedAttemptParams(p))
	default:
		return q.postgres.UpdateManagedAttempt(ctx, postgresgen.UpdateManagedAttemptParams(p))
	}
}
