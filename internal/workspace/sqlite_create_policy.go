package workspace

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const createPolicySchema = `CREATE TABLE workspace_create_policies (
	namespace TEXT PRIMARY KEY NOT NULL,
	revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
	policy BLOB,
	CHECK ((revision = 0 AND policy IS NULL) OR (revision > 0 AND policy IS NOT NULL))
);
CREATE TABLE workspace_create_policy_receipts (
	namespace TEXT NOT NULL,
	operator_id TEXT NOT NULL,
	request_id TEXT NOT NULL,
	expected_revision INTEGER NOT NULL,
	committed_revision INTEGER NOT NULL,
	policy BLOB NOT NULL,
	PRIMARY KEY (namespace, operator_id, request_id)
);
CREATE TABLE workspace_create_inputs (
	workspace_id TEXT PRIMARY KEY NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
	effective_ttl INTEGER NOT NULL,
	policy_revision INTEGER NOT NULL
);
CREATE TABLE workspace_create_policy_format (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	version INTEGER NOT NULL
);
INSERT INTO workspace_create_policy_format VALUES (1, 1);`

type PolicySQLiteStore struct{ *SQLiteStore }

// OpenSQLiteWithCreatePolicy upgrades a compatible store before making it
// available. Stop legacy writers first; the old create path ignores this policy.
func OpenSQLiteWithCreatePolicy(ctx context.Context, path string) (*PolicySQLiteStore, error) {
	store, err := OpenSQLite(ctx, path)
	if err != nil {
		return nil, err
	}
	if err := upgradeSQLiteCreatePolicy(ctx, store.db); err != nil {
		return nil, errors.Join(fmt.Errorf("upgrade Workspace creation policy: %w", err), store.Close())
	}
	return &PolicySQLiteStore{SQLiteStore: store}, nil
}

func upgradeSQLiteCreatePolicy(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema
		WHERE type = 'table' AND name = 'workspace_create_policy_format')`).Scan(&exists); err != nil {
		return err
	}
	if exists != 0 {
		var version int
		if err := tx.QueryRowContext(ctx, `SELECT version FROM workspace_create_policy_format WHERE id = 1`).Scan(&version); err != nil {
			return err
		}
		if version != 1 {
			return errors.New("unsupported Workspace creation policy format")
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx, createPolicySchema); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *PolicySQLiteStore) policyTransaction(ctx context.Context, namespace string) (*sql.Tx, error) {
	// OpenSQLite uses BEGIN IMMEDIATE, so even the first writer of a namespace
	// takes the gate before looking up a policy, operation, or receipt.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workspace_create_policies (namespace) VALUES (?) ON CONFLICT (namespace) DO NOTHING`, namespace); err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	return tx, nil
}

const readCreatePolicySQL = `SELECT revision, policy FROM workspace_create_policies WHERE namespace = ?`

func scanCreatePolicy(row *sql.Row) (CreatePolicy, error) {
	var policy CreatePolicy
	var data []byte
	err := row.Scan(&policy.Revision, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return CreatePolicy{}, nil
	}
	if err != nil || policy.Revision == 0 {
		return policy, err
	}
	if err := json.Unmarshal(data, &policy.Config); err != nil {
		return CreatePolicy{}, fmt.Errorf("decode Workspace creation policy: %w", err)
	}
	return policy, nil
}

func (s *PolicySQLiteStore) readCreatePolicy(ctx context.Context, namespace string) (CreatePolicy, error) {
	return scanCreatePolicy(s.db.QueryRowContext(ctx, readCreatePolicySQL, namespace))
}

func (s *PolicySQLiteStore) writeCreatePolicy(ctx context.Context, actor identity.Actor, requestID string, expected int64, cfg Config, validate func(Config) error) (CreatePolicyReceipt, error) {
	tx, err := s.policyTransaction(ctx, actor.Namespace)
	if err != nil {
		return CreatePolicyReceipt{}, err
	}
	defer func() { _ = tx.Rollback() }()
	receipt := CreatePolicyReceipt{Namespace: actor.Namespace, RequestID: requestID}
	var data []byte
	err = tx.QueryRowContext(ctx, `SELECT expected_revision, committed_revision, policy FROM workspace_create_policy_receipts
		WHERE namespace = ? AND operator_id = ? AND request_id = ?`, actor.Namespace, actor.SubjectID, requestID).
		Scan(&receipt.ExpectedRevision, &receipt.Policy.Revision, &data)
	if err == nil {
		if err := json.Unmarshal(data, &receipt.Policy.Config); err != nil {
			return CreatePolicyReceipt{}, fmt.Errorf("decode Workspace creation policy receipt: %w", err)
		}
		prior := receipt.Policy.Config
		if receipt.ExpectedRevision != expected || prior.DefaultImage != cfg.DefaultImage || prior.DefaultTTL != cfg.DefaultTTL || prior.MaxTTL != cfg.MaxTTL || !slices.Equal(prior.AllowedImages, cfg.AllowedImages) {
			return CreatePolicyReceipt{}, ErrCreatePolicyRequest
		}
		return receipt, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return CreatePolicyReceipt{}, err
	}
	var revision int64
	if err := tx.QueryRowContext(ctx, `SELECT revision FROM workspace_create_policies WHERE namespace = ?`, actor.Namespace).Scan(&revision); err != nil {
		return CreatePolicyReceipt{}, err
	}
	if revision != expected {
		return CreatePolicyReceipt{}, ErrCreatePolicyRevision
	}
	if err := validate(cfg); err != nil {
		return CreatePolicyReceipt{}, err
	}
	data, err = json.Marshal(cfg)
	if err != nil {
		return CreatePolicyReceipt{}, err
	}
	if err := tx.QueryRowContext(ctx, `UPDATE workspace_create_policies SET revision = revision + 1, policy = ? WHERE namespace = ? RETURNING revision`, data, actor.Namespace).Scan(&revision); err != nil {
		return CreatePolicyReceipt{}, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO workspace_create_policy_receipts
		(namespace, operator_id, request_id, expected_revision, committed_revision, policy)
		VALUES (?, ?, ?, ?, ?, ?)`, actor.Namespace, actor.SubjectID, requestID, expected, revision, data)
	if err != nil {
		return CreatePolicyReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		return CreatePolicyReceipt{}, err
	}
	receipt.ExpectedRevision = expected
	receipt.Policy = CreatePolicy{Revision: revision, Config: cfg}
	return receipt, nil
}

func (s *PolicySQLiteStore) prepareManagedCreate(ctx context.Context, actor identity.Actor, req CreateRequest, resolve func(Config) (string, time.Duration, error)) (createReservation, error) {
	tx, err := s.policyTransaction(ctx, actor.Namespace)
	if err != nil {
		return createReservation{}, err
	}
	defer func() { _ = tx.Rollback() }()
	record, err := scanRecord(tx.QueryRowContext(ctx, findSQLiteWorkspaceOperation, actor.Namespace, actor.SubjectID, req.OperationID))
	if err == nil {
		return createReservation{record: record}, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return createReservation{}, err
	}
	policy, err := scanCreatePolicy(tx.QueryRowContext(ctx, readCreatePolicySQL, actor.Namespace))
	if err != nil {
		return createReservation{}, err
	}
	if policy.Revision == 0 {
		return createReservation{}, ErrCreatePolicyUnavailable
	}
	image, ttl, err := resolve(policy.Config)
	if err != nil {
		return createReservation{}, err
	}
	record = Record{ID: rand.Text(), Owner: actor, Request: req, Image: image}
	if _, err := tx.ExecContext(ctx, insertSQLiteWorkspace, record.ID, actor.Namespace, actor.SubjectID, req.OperationID, req.Image, req.TTL, image); err != nil {
		return createReservation{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO workspace_create_inputs (workspace_id, effective_ttl, policy_revision) VALUES (?, ?, ?)`, record.ID, ttl, policy.Revision); err != nil {
		return createReservation{}, err
	}
	if err := tx.Commit(); err != nil {
		return createReservation{}, err
	}
	return createReservation{record: record, ttl: ttl, fresh: true}, nil
}
