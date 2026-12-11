// Package storage implements Workspace persistence with SQLite, MySQL, and PostgreSQL.
package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/workspace/storage/internal/sqlitegen"
)

type SQLiteStore struct{ baseStore }
type ServerStore struct{ baseStore }

type baseStore struct {
	db *sql.DB
	queries
}

var (
	_ workspace.Store = (*SQLiteStore)(nil)
	_ workspace.Store = (*ServerStore)(nil)
)

// Only the selected engine's bindings are present. Operation code below owns
// locking and translates generated types before crossing the Workspace port.
type queries struct {
	sqlite   *sqlitegen.Queries
	mysql    *mysqlgen.Queries
	postgres *postgresgen.Queries
}

func (s *baseStore) Close() error { return s.db.Close() }

func (s *baseStore) begin(ctx context.Context) (*sql.Tx, queries, error) {
	var opts *sql.TxOptions
	if s.sqlite == nil {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	// SQLite opens transactions with BEGIN IMMEDIATE; the server engines
	// use row locks or atomic upserts in the operation's named statements.
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, queries{}, err
	}
	var q queries
	switch {
	case s.sqlite != nil:
		q.sqlite = s.sqlite.WithTx(tx)
	case s.mysql != nil:
		q.mysql = s.mysql.WithTx(tx)
	default:
		q.postgres = s.postgres.WithTx(tx)
	}
	return tx, q, nil
}

func (s *baseStore) write(ctx context.Context, fn func(queries) error) error {
	tx, q, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(q); err != nil {
		return err
	}
	return tx.Commit()
}

func notFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return workspace.ErrNotFound
	}
	return err
}

func requireRow(n int64, err error) error {
	if err == nil && n == 0 {
		return workspace.ErrNotFound
	}
	return err
}

// Frame the variable-length fields: e.g. ("ab", "c") is not ("a", "bc").
func operationKey(actor identity.Actor, operationID string) [sha256.Size]byte {
	h := sha256.New()
	var length [8]byte
	for _, value := range [...]string{actor.Namespace, actor.SubjectID, operationID} {
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		h.Write(length[:])
		h.Write([]byte(value))
	}
	var key [sha256.Size]byte
	h.Sum(key[:0])
	return key
}

func mysqlDuplicate(err error) bool {
	var duplicate *mysql.MySQLError
	return errors.As(err, &duplicate) && duplicate.Number == 1062
}

func (s *baseStore) FindOperation(ctx context.Context, actor identity.Actor, operationID string) (workspace.Record, error) {
	return s.findOperation(ctx, actor, operationID)
}

func (q queries) findOperation(ctx context.Context, actor identity.Actor, operationID string) (workspace.Record, error) {
	if q.sqlite != nil {
		r, err := q.sqlite.FindOperation(ctx, sqlitegen.FindOperationParams{Namespace: actor.Namespace, OwnerID: actor.SubjectID, OperationID: operationID})
		return sqliteRecord(r, err)
	}
	key := operationKey(actor, operationID)
	if q.mysql != nil {
		r, err := q.mysql.FindOperation(ctx, mysqlgen.FindOperationParams{OperationKey: key[:], Namespace: []byte(actor.Namespace), OwnerID: []byte(actor.SubjectID), OperationID: []byte(operationID)})
		return mysqlRecord(r, err)
	}
	r, err := q.postgres.FindOperation(ctx, postgresgen.FindOperationParams{OperationKey: key[:], Namespace: []byte(actor.Namespace), OwnerID: []byte(actor.SubjectID), OperationID: operationID})
	return postgresRecord(r, err)
}

func (s *baseStore) FindWorkspace(ctx context.Context, actor identity.Actor, id string) (workspace.Record, error) {
	switch {
	case s.sqlite != nil:
		r, err := s.sqlite.FindWorkspace(ctx, sqlitegen.FindWorkspaceParams{Namespace: actor.Namespace, OwnerID: actor.SubjectID, ID: id})
		return sqliteRecord(r, err)
	case s.mysql != nil:
		r, err := s.mysql.FindWorkspace(ctx, mysqlgen.FindWorkspaceParams{Namespace: []byte(actor.Namespace), OwnerID: []byte(actor.SubjectID), ID: []byte(id)})
		return mysqlRecord(mysqlgen.FindOperationRow(r), err)
	default:
		r, err := s.postgres.FindWorkspace(ctx, postgresgen.FindWorkspaceParams{Namespace: []byte(actor.Namespace), OwnerID: []byte(actor.SubjectID), ID: []byte(id)})
		return postgresRecord(postgresgen.FindOperationRow(r), err)
	}
}

func sqliteRecord(r sqlitegen.Workspace, err error) (workspace.Record, error) {
	return makeRecord(r.ID, r.Namespace, r.OwnerID, r.OperationID, r.RequestedImage, r.RequestedTtl, r.Image, r.ProviderID, r.ExpiresAt, r.Deleted != 0, err)
}

func mysqlRecord(r mysqlgen.FindOperationRow, err error) (workspace.Record, error) {
	return makeRecord(string(r.ID), string(r.Namespace), string(r.OwnerID), string(r.OperationID), string(r.RequestedImage), r.RequestedTtl, string(r.Image), string(r.ProviderID), r.ExpiresAt, r.Deleted, err)
}

func postgresRecord(r postgresgen.FindOperationRow, err error) (workspace.Record, error) {
	return makeRecord(string(r.ID), string(r.Namespace), string(r.OwnerID), r.OperationID, r.RequestedImage, r.RequestedTtl, r.Image, string(r.ProviderID), r.ExpiresAt, r.Deleted, err)
}

func makeRecord(id, namespace, owner, operation, requestedImage string, requestedTTL int64, image, providerID, expires string, deleted bool, err error) (workspace.Record, error) {
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return workspace.Record{}, workspace.ErrNotFound
		}
		return workspace.Record{}, fmt.Errorf("read workspace record: %w", err)
	}
	r := workspace.Record{
		ID: id, Image: image, ProviderID: providerID, Deleted: deleted,
		Owner:   identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: owner}},
		Request: workspace.CreateRequest{OperationID: operation, Image: requestedImage, TTL: time.Duration(requestedTTL)},
	}
	if expires != "" {
		r.ExpiresAt, err = time.Parse(time.RFC3339Nano, expires)
		if err != nil {
			return workspace.Record{}, fmt.Errorf("read workspace expiration: %w", err)
		}
	}
	return r, nil
}

func sqliteWorkspaceParams(r workspace.Record) sqlitegen.InsertWorkspaceParams {
	return sqlitegen.InsertWorkspaceParams{ID: r.ID, Namespace: r.Owner.Namespace, OwnerID: r.Owner.SubjectID,
		OperationID: r.Request.OperationID, RequestedImage: r.Request.Image, RequestedTtl: int64(r.Request.TTL), Image: r.Image}
}

func mysqlWorkspaceParams(r workspace.Record, key []byte) mysqlgen.InsertWorkspaceParams {
	return mysqlgen.InsertWorkspaceParams{ID: []byte(r.ID), OperationKey: key, Namespace: []byte(r.Owner.Namespace), OwnerID: []byte(r.Owner.SubjectID),
		OperationID: []byte(r.Request.OperationID), RequestedImage: []byte(r.Request.Image), RequestedTtl: int64(r.Request.TTL), Image: []byte(r.Image)}
}

func postgresWorkspaceParams(r workspace.Record, key []byte) postgresgen.InsertWorkspaceParams {
	return postgresgen.InsertWorkspaceParams{ID: []byte(r.ID), OperationKey: key, Namespace: []byte(r.Owner.Namespace), OwnerID: []byte(r.Owner.SubjectID),
		OperationID: r.Request.OperationID, RequestedImage: r.Request.Image, RequestedTtl: int64(r.Request.TTL), Image: r.Image}
}

func (s *baseStore) Reserve(ctx context.Context, record workspace.Record) (bool, error) {
	if s.sqlite != nil {
		n, err := s.sqlite.ReserveWorkspace(ctx, sqlitegen.ReserveWorkspaceParams(sqliteWorkspaceParams(record)))
		return n == 1, err
	}
	key := operationKey(record.Owner, record.Request.OperationID)
	if s.postgres != nil {
		n, err := s.postgres.ReserveWorkspace(ctx, postgresgen.ReserveWorkspaceParams(postgresWorkspaceParams(record, key[:])))
		return n == 1, err
	}
	p := mysqlWorkspaceParams(record, key[:])
	err := s.mysql.InsertWorkspace(ctx, p)
	if mysqlDuplicate(err) {
		// Do not quietly retry a workspace ID collision as an operation replay.
		existing, readErr := s.mysql.FindOperationKeyByID(ctx, p.ID)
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
	return true, nil
}

func (s *baseStore) ReleaseReservation(ctx context.Context, id string) error {
	switch {
	case s.sqlite != nil:
		return requireRow(s.sqlite.ReleaseReservation(ctx, id))
	case s.mysql != nil:
		return requireRow(s.mysql.ReleaseReservation(ctx, []byte(id)))
	default:
		return requireRow(s.postgres.ReleaseReservation(ctx, []byte(id)))
	}
}

func (s *baseStore) Bind(ctx context.Context, id string, runtime workspace.Runtime) (time.Time, error) {
	// A lost response can race the original caller. Both can bind the same
	// sandbox, but neither can change the other's expiration or ID.
	expires := runtime.ExpiresAt.UTC().Format(time.RFC3339Nano)
	var err error
	if s.sqlite != nil {
		expires, err = s.sqlite.BindWorkspace(ctx, sqlitegen.BindWorkspaceParams{ID: id, ProviderID: runtime.ID, ExpiresAt: expires})
	} else {
		workspaceID := []byte(id)
		err = s.write(ctx, func(q queries) error {
			bound, previous, err := q.lockWorkspaceBinding(ctx, workspaceID)
			if err != nil {
				return err
			}
			switch string(bound) {
			case "":
				p := mysqlgen.BindWorkspaceParams{ID: workspaceID, ProviderID: []byte(runtime.ID), ExpiresAt: expires}
				if q.mysql != nil {
					return q.mysql.BindWorkspace(ctx, p)
				}
				return q.postgres.BindWorkspace(ctx, postgresgen.BindWorkspaceParams(p))
			case runtime.ID:
				expires = previous
				return nil
			default:
				return workspace.ErrNotFound
			}
		})
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("bind workspace to provider sandbox: %w", notFound(err))
	}
	return time.Parse(time.RFC3339Nano, expires)
}

func (q queries) lockWorkspaceBinding(ctx context.Context, id []byte) ([]byte, string, error) {
	if q.mysql != nil {
		r, err := q.mysql.LockWorkspaceBinding(ctx, id)
		return r.ProviderID, r.ExpiresAt, err
	}
	r, err := q.postgres.LockWorkspaceBinding(ctx, id)
	return r.ProviderID, r.ExpiresAt, err
}

func (s *baseStore) MarkDeleted(ctx context.Context, id string) error {
	switch {
	case s.sqlite != nil:
		return s.sqlite.MarkDeleted(ctx, id)
	case s.mysql != nil:
		return s.mysql.MarkDeleted(ctx, []byte(id))
	default:
		return s.postgres.MarkDeleted(ctx, []byte(id))
	}
}

func (s *baseStore) ListWorkspaces(ctx context.Context, actor identity.Actor, after string, limit int) ([]workspace.Summary, string, error) {
	switch {
	case s.sqlite != nil:
		rows, err := s.sqlite.ListWorkspaces(ctx, sqlitegen.ListWorkspacesParams{Namespace: actor.Namespace, OwnerID: actor.SubjectID, AfterID: after, PageSize: int64(limit + 1)})
		return workspacePage(rows, limit, err, func(row sqlitegen.ListWorkspacesRow) (string, string, string) {
			return row.ID, row.Image, row.ExpiresAt
		})
	case s.mysql != nil:
		rows, err := s.mysql.ListWorkspaces(ctx, mysqlgen.ListWorkspacesParams{Namespace: []byte(actor.Namespace), OwnerID: []byte(actor.SubjectID), AfterID: []byte(after), Limit: int32(limit + 1)})
		return workspacePage(rows, limit, err, func(row mysqlgen.ListWorkspacesRow) (string, string, string) {
			return string(row.ID), string(row.Image), row.ExpiresAt
		})
	default:
		rows, err := s.postgres.ListWorkspaces(ctx, postgresgen.ListWorkspacesParams{Namespace: []byte(actor.Namespace), OwnerID: []byte(actor.SubjectID), AfterID: []byte(after), PageSize: int32(limit + 1)})
		return workspacePage(rows, limit, err, func(row postgresgen.ListWorkspacesRow) (string, string, string) {
			return string(row.ID), row.Image, row.ExpiresAt
		})
	}
}

func workspacePage[R any](rows []R, limit int, err error, fields func(R) (string, string, string)) ([]workspace.Summary, string, error) {
	if err != nil {
		return nil, "", fmt.Errorf("list workspace bindings: %w", err)
	}
	if len(rows) == 0 {
		return nil, "", nil
	}
	page := make([]workspace.Summary, 0, min(len(rows), limit))
	for _, row := range rows[:cap(page)] {
		id, image, expires := fields(row)
		expiry, err := time.Parse(time.RFC3339Nano, expires)
		if err != nil {
			return nil, "", fmt.Errorf("read workspace expiration: %w", err)
		}
		page = append(page, workspace.Summary{ID: id, Image: image, RecordedExpiresAt: expiry})
	}
	var next string
	if len(rows) > len(page) {
		next = page[len(page)-1].ID
	}
	return page, next, nil
}
