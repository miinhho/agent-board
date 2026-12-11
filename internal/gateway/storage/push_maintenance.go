package storage

import (
	"context"
	"database/sql"
	"errors"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

// InventoryColdSQLitePush visits Access-bound pending records in checkpointed
// state. The caller holds exclusive filesystem custody; no provider is called.
func InventoryColdSQLitePush(ctx context.Context, path string, visit func(gateway.OfflinePushRecord) error) error {
	return schemainit.InspectColdSQLite(ctx, path, "gateway", func(ctx context.Context, conn schemainit.Conn) error {
		rows, err := sqlitegen.New(conn).ListColdPush(ctx)
		if err != nil {
			return err
		}
		for _, row := range rows {
			r := coldPushRecord(sqlitegen.GetColdPushRow(row))
			if !r.Valid() {
				return schemainit.ErrIncompatible
			}
			if err := visit(r); err != nil {
				return err
			}
		}
		return nil
	})
}

// RetireColdSQLitePush compares and removes exactly the inventoried record.
// The caller must hold exclusive filesystem custody and independently establish
// provider-side quiescence, removal and absence, and preserve a cold backup.
func RetireColdSQLitePush(ctx context.Context, path string, expected gateway.OfflinePushRecord) (err error) {
	if !expected.Valid() {
		return gateway.ErrInvalid
	}
	validate := func(ctx context.Context, conn schemainit.Conn) error {
		orphan, err := sqlitegen.New(conn).HasColdPushOrphans(ctx)
		if err == nil && orphan != 0 {
			return schemainit.ErrIncompatible
		}
		return err
	}
	if err := schemainit.InspectColdSQLite(ctx, path, "gateway", validate); err != nil {
		return err
	}
	db, err := schemainit.OpenExistingSQLite(ctx, path, "gateway", validate)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	return inTransaction(ctx, db, nil, func(tx *sql.Tx) error {
		q := sqlitegen.New(tx)
		row, err := q.GetColdPush(ctx, sqlitegen.GetColdPushParams{TaskID: expected.Task, ID: expected.ID})
		if errors.Is(err, sql.ErrNoRows) {
			return gateway.ErrConflict
		}
		if err != nil {
			return err
		}
		r := coldPushRecord(row)
		if !r.Valid() {
			return schemainit.ErrIncompatible
		}
		if r != expected {
			return gateway.ErrConflict
		}
		result, err := q.DeleteColdPush(ctx, sqlitegen.DeleteColdPushParams{TaskID: expected.Task, ID: expected.ID, RemoteID: expected.RemoteID})
		return requireChange(result, err, gateway.ErrConflict)
	})
}

func coldPushRecord(row sqlitegen.GetColdPushRow) gateway.OfflinePushRecord {
	return gateway.OfflinePushRecord{Endpoint: row.Endpoint.String, UpstreamTask: row.UpstreamID.String, Task: row.TaskID, ID: row.ID, RemoteID: row.RemoteID, AuthorityID: row.AccessAuthority.String, CredentialID: row.AccessCredential.String}
}
