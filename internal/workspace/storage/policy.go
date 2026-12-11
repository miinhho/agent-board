package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/sqlitegen"
)

type PolicySQLiteStore struct {
	*SQLiteStore
	policyStore
}

type PolicyServerStore struct {
	*ServerStore
	policyStore
}

type policyStore struct{ base *baseStore }

var (
	_ workspace.PolicyStore = (*PolicySQLiteStore)(nil)
	_ workspace.PolicyStore = (*PolicyServerStore)(nil)
)

// OpenSQLiteWithCreatePolicy installs all managed tables together or reopens a
// completed managed database. It never adds policy tables to a static store.
func OpenSQLiteWithCreatePolicy(ctx context.Context, path string) (*PolicySQLiteStore, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: a workspace database path is required", workspace.ErrInvalidArgument)
	}
	db, err := schemainit.OpenValidatedSQLite(ctx, path, "workspace", sqliteSchema+sqlitePolicySchema, validateSQLiteCreatePolicy)
	if err != nil {
		return nil, err
	}
	return managedSQLiteStore(newSQLiteStore(db)), nil
}

func managedSQLiteStore(store *SQLiteStore) *PolicySQLiteStore {
	return &PolicySQLiteStore{SQLiteStore: store, policyStore: policyStore{base: &store.baseStore}}
}

// OpenServerStoreWithCreatePolicy installs or reopens a managed Workspace database.
func OpenServerStoreWithCreatePolicy(ctx context.Context, driver, dsn string) (*PolicyServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	return initializeInstalledServer(ctx, driver, db)
}

// OpenInstalledServer opens the managed Workspace database through a configured connector.
func OpenInstalledServer(ctx context.Context, connector serverdb.Connector) (*PolicyServerStore, error) {
	db, err := connector.Open(ctx)
	if err != nil {
		return nil, err
	}
	return initializeInstalledServer(ctx, connector.Driver(), db)
}

func initializeInstalledServer(ctx context.Context, driver string, db *sql.DB) (*PolicyServerStore, error) {
	store, err := initializeServerStore(ctx, driver, db, true)
	if err != nil {
		return nil, err
	}
	return &PolicyServerStore{ServerStore: store, policyStore: policyStore{base: &store.baseStore}}, nil
}

// sqlite_schema retains the table DDL but omits its trailing semicolon.
var managedWorkspaceTables = func() map[string]struct{} {
	tables := make(map[string]struct{})
	for ddl := range strings.SplitSeq(sqliteSchema+sqlitePolicySchema, ";") {
		if ddl = strings.TrimSpace(ddl); strings.HasPrefix(ddl, "CREATE TABLE ") {
			tables[ddl] = struct{}{}
		}
	}
	return tables
}()

func validateSQLiteCreatePolicy(ctx context.Context, conn schemainit.Conn) error {
	rows, err := conn.QueryContext(ctx, `SELECT sql FROM main.sqlite_schema
		WHERE name != 'workspace_schema_namespace_v1' AND name NOT GLOB 'sqlite_*'`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	count := 0
	for rows.Next() {
		var ddl string
		if err := rows.Scan(&ddl); err != nil {
			return err
		}
		if _, ok := managedWorkspaceTables[ddl]; !ok {
			return errInstalledWorkspaceFormat
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != len(managedWorkspaceTables) {
		return errInstalledWorkspaceFormat
	}
	return sqlitePolicyVersion(ctx, conn)
}

type policyRow struct {
	revision int64
	data     []byte
}

func (r policyRow) decode() (workspace.CreatePolicy, error) {
	p := workspace.CreatePolicy{Revision: r.revision}
	if p.Revision != 0 {
		if err := json.Unmarshal(r.data, &p.Config); err != nil {
			return workspace.CreatePolicy{}, fmt.Errorf("decode Workspace creation policy: %w", err)
		}
	}
	return p, nil
}

func (s policyStore) ReadCreatePolicy(ctx context.Context, namespace string) (workspace.CreatePolicy, error) {
	r, err := s.base.readPolicy(ctx, namespace)
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.CreatePolicy{}, nil
	}
	if err != nil {
		return workspace.CreatePolicy{}, err
	}
	return r.decode()
}

func (q queries) readPolicy(ctx context.Context, namespace string) (policyRow, error) {
	switch {
	case q.sqlite != nil:
		r, err := q.sqlite.ReadCreatePolicy(ctx, namespace)
		return policyRow{revision: r.Revision, data: r.Policy}, err
	case q.mysql != nil:
		r, err := q.mysql.ReadCreatePolicy(ctx, []byte(namespace))
		return policyRow{revision: r.Revision, data: r.Policy}, err
	default:
		r, err := q.postgres.ReadCreatePolicy(ctx, []byte(namespace))
		return policyRow{revision: r.Revision, data: r.Policy}, err
	}
}

func (s policyStore) beginPolicyWrite(ctx context.Context, namespace string) (*sql.Tx, queries, policyRow, error) {
	tx, q, err := s.base.begin(ctx)
	if err != nil {
		return nil, queries{}, policyRow{}, err
	}
	r, err := q.lockPolicy(ctx, namespace)
	if err != nil {
		_ = tx.Rollback()
		return nil, queries{}, policyRow{}, err
	}
	return tx, q, r, nil
}

func (q queries) lockPolicy(ctx context.Context, namespace string) (policyRow, error) {
	// SQLite already excludes other writers with BEGIN IMMEDIATE. A server
	// waits on only this namespace row, even before the first policy exists.
	if q.sqlite != nil {
		if err := q.sqlite.EnsurePolicyNamespace(ctx, namespace); err != nil {
			return policyRow{}, err
		}
		return q.readPolicy(ctx, namespace)
	}
	key := []byte(namespace)
	if q.mysql != nil {
		if err := q.mysql.EnsurePolicyNamespace(ctx, key); err != nil {
			return policyRow{}, err
		}
		r, err := q.mysql.LockCreatePolicy(ctx, key)
		return policyRow{revision: r.Revision, data: r.Policy}, err
	}
	if err := q.postgres.EnsurePolicyNamespace(ctx, key); err != nil {
		return policyRow{}, err
	}
	r, err := q.postgres.LockCreatePolicy(ctx, key)
	return policyRow{revision: r.Revision, data: r.Policy}, err
}

func (s policyStore) WriteCreatePolicy(ctx context.Context, actor identity.Actor, requestID string, expected int64, cfg workspace.Config, validate func(workspace.Config) error) (workspace.CreatePolicyReceipt, error) {
	tx, q, current, err := s.beginPolicyWrite(ctx, actor.Namespace)
	if err != nil {
		return workspace.CreatePolicyReceipt{}, err
	}
	defer func() { _ = tx.Rollback() }()
	receipt := workspace.CreatePolicyReceipt{Namespace: actor.Namespace, RequestID: requestID}
	priorRevision, committedRevision, data, err := q.readPolicyReceipt(ctx, actor, requestID)
	if err == nil {
		var prior workspace.Config
		if err := json.Unmarshal(data, &prior); err != nil {
			return workspace.CreatePolicyReceipt{}, fmt.Errorf("decode Workspace creation policy receipt: %w", err)
		}
		if priorRevision != expected || prior.DefaultImage != cfg.DefaultImage || prior.DefaultTTL != cfg.DefaultTTL || prior.MaxTTL != cfg.MaxTTL || !slices.Equal(prior.AllowedImages, cfg.AllowedImages) {
			return workspace.CreatePolicyReceipt{}, workspace.ErrCreatePolicyRequest
		}
		receipt.ExpectedRevision = priorRevision
		receipt.Policy = workspace.CreatePolicy{Revision: committedRevision, Config: prior}
		return receipt, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return workspace.CreatePolicyReceipt{}, err
	}
	if current.revision != expected {
		return workspace.CreatePolicyReceipt{}, workspace.ErrCreatePolicyRevision
	}
	if err := validate(cfg); err != nil {
		return workspace.CreatePolicyReceipt{}, err
	}
	data, err = json.Marshal(cfg)
	if err != nil {
		return workspace.CreatePolicyReceipt{}, err
	}
	revision := current.revision + 1
	if err := q.writePolicyReceipt(ctx, actor, requestID, expected, revision, data); err != nil {
		return workspace.CreatePolicyReceipt{}, err
	}
	if err := tx.Commit(); err != nil {
		return workspace.CreatePolicyReceipt{}, err
	}
	receipt.ExpectedRevision = expected
	receipt.Policy = workspace.CreatePolicy{Revision: revision, Config: cfg}
	return receipt, nil
}

func (q queries) readPolicyReceipt(ctx context.Context, actor identity.Actor, requestID string) (int64, int64, []byte, error) {
	if q.sqlite != nil {
		r, err := q.sqlite.ReadCreateReceipt(ctx, sqlitegen.ReadCreateReceiptParams{Namespace: actor.Namespace, OperatorID: actor.SubjectID, RequestID: requestID})
		return r.ExpectedRevision, r.CommittedRevision, r.Policy, err
	}
	key := operationKey(actor, requestID)
	p := mysqlgen.ReadCreateReceiptParams{Namespace: []byte(actor.Namespace), OperatorID: []byte(actor.SubjectID), RequestID: []byte(requestID), RequestKey: key[:]}
	if q.mysql != nil {
		r, err := q.mysql.ReadCreateReceipt(ctx, p)
		return r.ExpectedRevision, r.CommittedRevision, r.Policy, err
	}
	r, err := q.postgres.ReadCreateReceipt(ctx, postgresgen.ReadCreateReceiptParams(p))
	return r.ExpectedRevision, r.CommittedRevision, r.Policy, err
}

func (q queries) writePolicyReceipt(ctx context.Context, actor identity.Actor, requestID string, expected, revision int64, data []byte) error {
	if q.sqlite != nil {
		if err := q.sqlite.UpdateCreatePolicy(ctx, sqlitegen.UpdateCreatePolicyParams{Namespace: actor.Namespace, Revision: revision, Policy: data}); err != nil {
			return err
		}
		return q.sqlite.WriteCreateReceipt(ctx, sqlitegen.WriteCreateReceiptParams{Namespace: actor.Namespace, OperatorID: actor.SubjectID,
			RequestID: requestID, ExpectedRevision: expected, CommittedRevision: revision, Policy: data})
	}
	key := operationKey(actor, requestID)
	p := mysqlgen.WriteCreateReceiptParams{Namespace: []byte(actor.Namespace), OperatorID: []byte(actor.SubjectID), RequestID: []byte(requestID), RequestKey: key[:],
		ExpectedRevision: expected, CommittedRevision: revision, Policy: data}
	update := mysqlgen.UpdateCreatePolicyParams{Namespace: p.Namespace, Revision: revision, Policy: data}
	if q.mysql != nil {
		if err := q.mysql.UpdateCreatePolicy(ctx, update); err != nil {
			return err
		}
		return q.mysql.WriteCreateReceipt(ctx, p)
	}
	if err := q.postgres.UpdateCreatePolicy(ctx, postgresgen.UpdateCreatePolicyParams(update)); err != nil {
		return err
	}
	return q.postgres.WriteCreateReceipt(ctx, postgresgen.WriteCreateReceiptParams(p))
}

func (s policyStore) PrepareManagedCreate(ctx context.Context, actor identity.Actor, req workspace.CreateRequest, resolve func(workspace.Config) (string, time.Duration, error)) (workspace.CreateReservation, error) {
	tx, q, current, err := s.beginPolicyWrite(ctx, actor.Namespace)
	if err != nil {
		return workspace.CreateReservation{}, err
	}
	defer func() { _ = tx.Rollback() }()
	record, err := q.findOperation(ctx, actor, req.OperationID)
	if err == nil {
		return workspace.CreateReservation{Record: record}, nil
	}
	if !errors.Is(err, workspace.ErrNotFound) {
		return workspace.CreateReservation{}, err
	}
	if current.revision == 0 {
		return workspace.CreateReservation{}, workspace.ErrCreatePolicyUnavailable
	}
	policy, err := current.decode()
	if err != nil {
		return workspace.CreateReservation{}, err
	}
	image, ttl, err := resolve(policy.Config)
	if err != nil {
		return workspace.CreateReservation{}, err
	}
	record = workspace.Record{ID: rand.Text(), Owner: actor, Request: req, Image: image}
	if err := q.insertManagedCreate(ctx, record, ttl, policy.Revision); err != nil {
		return workspace.CreateReservation{}, err
	}
	if err := tx.Commit(); err != nil {
		return workspace.CreateReservation{}, err
	}
	return workspace.CreateReservation{Record: record, TTL: ttl, Fresh: true}, nil
}

func (q queries) insertManagedCreate(ctx context.Context, record workspace.Record, ttl time.Duration, revision int64) error {
	if q.sqlite != nil {
		if err := q.sqlite.InsertWorkspace(ctx, sqliteWorkspaceParams(record)); err != nil {
			return err
		}
		return q.sqlite.PinCreateInputs(ctx, sqlitegen.PinCreateInputsParams{WorkspaceID: record.ID, EffectiveTtl: int64(ttl), PolicyRevision: revision})
	}
	key := operationKey(record.Owner, record.Request.OperationID)
	if q.mysql != nil {
		p := mysqlWorkspaceParams(record, key[:])
		if err := q.mysql.InsertWorkspace(ctx, p); err != nil {
			return err
		}
		return q.mysql.PinCreateInputs(ctx, mysqlgen.PinCreateInputsParams{WorkspaceID: p.ID, EffectiveTtl: int64(ttl), PolicyRevision: revision})
	}
	p := postgresWorkspaceParams(record, key[:])
	if err := q.postgres.InsertWorkspace(ctx, p); err != nil {
		return err
	}
	return q.postgres.PinCreateInputs(ctx, postgresgen.PinCreateInputsParams{WorkspaceID: p.ID, EffectiveTtl: int64(ttl), PolicyRevision: revision})
}
