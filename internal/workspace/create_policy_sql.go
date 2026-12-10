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

const (
	readCreatePolicySQL   = `SELECT revision, policy FROM workspace_create_policies WHERE namespace = ?`
	readPolicyRevisionSQL = `SELECT revision FROM workspace_create_policies WHERE namespace = ?`
	readCreateReceiptSQL  = `SELECT expected_revision, committed_revision, policy FROM workspace_create_policy_receipts
		WHERE namespace = ? AND operator_id = ? AND request_id = ?`
	updateCreatePolicySQL = `UPDATE workspace_create_policies SET revision = ?, policy = ? WHERE namespace = ?`
	writeCreateReceiptSQL = `INSERT INTO workspace_create_policy_receipts
		(namespace, operator_id, request_id, expected_revision, committed_revision, policy`
	reserveCreateInputsSQL = `INSERT INTO workspace_create_inputs (workspace_id, effective_ttl, policy_revision) VALUES (?, ?, ?)`
)

type policySQL struct {
	gate, lock, read, revision, update, readReceipt, writeReceipt, findOperation, insertOperation, pinInputs string
}

type policySQLStore struct {
	pool    *sql.DB
	queries *policySQL
	server  bool
}

func (s policySQLStore) policyKey(value string) any {
	if s.server {
		return []byte(value)
	}
	return value
}

func (s policySQLStore) policyTransaction(ctx context.Context, namespace string) (*sql.Tx, error) {
	var opts *sql.TxOptions
	if s.server {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := s.pool.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	key := s.policyKey(namespace)
	if _, err := tx.ExecContext(ctx, s.queries.gate, key); err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	// SQLite already excludes other writers with BEGIN IMMEDIATE. A server
	// waits on only this namespace row, even before the first policy exists.
	if s.queries.lock != "" {
		var locked int
		if err := tx.QueryRowContext(ctx, s.queries.lock, key).Scan(&locked); err != nil {
			_ = tx.Rollback()
			return nil, err
		}
	}
	return tx, nil
}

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

func (s policySQLStore) readCreatePolicy(ctx context.Context, namespace string) (CreatePolicy, error) {
	return scanCreatePolicy(s.pool.QueryRowContext(ctx, s.queries.read, s.policyKey(namespace)))
}

func (s policySQLStore) writeCreatePolicy(ctx context.Context, actor identity.Actor, requestID string, expected int64, cfg Config, validate func(Config) error) (CreatePolicyReceipt, error) {
	tx, err := s.policyTransaction(ctx, actor.Namespace)
	if err != nil {
		return CreatePolicyReceipt{}, err
	}
	defer func() { _ = tx.Rollback() }()
	receipt := CreatePolicyReceipt{Namespace: actor.Namespace, RequestID: requestID}
	namespace, operator, request := s.policyKey(actor.Namespace), s.policyKey(actor.SubjectID), s.policyKey(requestID)
	var row *sql.Row
	var key [32]byte
	if s.server {
		key = operationKey(actor, requestID)
		row = tx.QueryRowContext(ctx, s.queries.readReceipt, namespace, operator, request, key[:])
	} else {
		row = tx.QueryRowContext(ctx, s.queries.readReceipt, namespace, operator, request)
	}
	var data []byte
	err = row.Scan(&receipt.ExpectedRevision, &receipt.Policy.Revision, &data)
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
	if err := tx.QueryRowContext(ctx, s.queries.revision, namespace).Scan(&revision); err != nil {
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
	revision++
	if _, err := tx.ExecContext(ctx, s.queries.update, revision, data, namespace); err != nil {
		return CreatePolicyReceipt{}, err
	}
	if s.server {
		_, err = tx.ExecContext(ctx, s.queries.writeReceipt, namespace, operator, request, expected, revision, data, key[:])
	} else {
		_, err = tx.ExecContext(ctx, s.queries.writeReceipt, namespace, operator, request, expected, revision, data)
	}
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

func (s policySQLStore) prepareManagedCreate(ctx context.Context, actor identity.Actor, req CreateRequest, resolve func(Config) (string, time.Duration, error)) (createReservation, error) {
	tx, err := s.policyTransaction(ctx, actor.Namespace)
	if err != nil {
		return createReservation{}, err
	}
	defer func() { _ = tx.Rollback() }()
	namespace, owner := s.policyKey(actor.Namespace), s.policyKey(actor.SubjectID)
	var row *sql.Row
	var key [32]byte
	if s.server {
		key = operationKey(actor, req.OperationID)
		row = tx.QueryRowContext(ctx, s.queries.findOperation, key[:], namespace, owner, req.OperationID)
	} else {
		row = tx.QueryRowContext(ctx, s.queries.findOperation, namespace, owner, req.OperationID)
	}
	record, err := scanRecord(row)
	if err == nil {
		return createReservation{record: record}, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return createReservation{}, err
	}
	policy, err := scanCreatePolicy(tx.QueryRowContext(ctx, s.queries.read, namespace))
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
	id := s.policyKey(record.ID)
	if s.server {
		_, err = tx.ExecContext(ctx, s.queries.insertOperation, id, key[:], namespace, owner, req.OperationID, req.Image, req.TTL, image)
	} else {
		_, err = tx.ExecContext(ctx, s.queries.insertOperation, id, namespace, owner, req.OperationID, req.Image, req.TTL, image)
	}
	if err != nil {
		return createReservation{}, err
	}
	if _, err := tx.ExecContext(ctx, s.queries.pinInputs, id, ttl, policy.Revision); err != nil {
		return createReservation{}, err
	}
	if err := tx.Commit(); err != nil {
		return createReservation{}, err
	}
	return createReservation{record: record, ttl: ttl, fresh: true}, nil
}
