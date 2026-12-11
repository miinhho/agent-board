package gateway

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

// OfflinePushRecord identifies an exact provider configuration without its
// callback credential, notification token, or destination credentials.
type OfflinePushRecord struct {
	Endpoint     string `json:"provider_endpoint"`
	UpstreamTask string `json:"provider_task_id"`
	Task         string `json:"task_id"`
	ID           string `json:"config_id"`
	RemoteID     string `json:"provider_config_id"`
	AuthorityID  string `json:"authority_id"`
	CredentialID string `json:"credential_id"`
}

func (r OfflinePushRecord) valid() bool {
	return ValidateA2AHTTPS(r.Endpoint) == nil && r.Task != "" && r.UpstreamTask != "" && r.ID != "" && r.RemoteID != "" &&
		r.AuthorityID != "" && r.CredentialID != ""
}

// InventoryColdSQLitePush visits Access-bound pending records in checkpointed
// state. The caller holds exclusive filesystem custody; no provider is called.
func InventoryColdSQLitePush(ctx context.Context, path string, visit func(OfflinePushRecord) error) error {
	return schemainit.InspectColdSQLite(ctx, path, "gateway", func(ctx context.Context, conn schemainit.Conn) error {
		return visitColdPushRows(ctx, conn, coldPendingPush+` ORDER BY b.task_id, b.id`, visit)
	})
}

// RetireColdSQLitePush compares and removes exactly the inventoried record.
// The caller must hold exclusive filesystem custody and independently establish
// provider-side quiescence, removal and absence, and preserve a cold backup.
func RetireColdSQLitePush(ctx context.Context, path string, expected OfflinePushRecord) (err error) {
	if !expected.valid() {
		return ErrInvalid
	}
	validate := func(ctx context.Context, conn schemainit.Conn) error {
		var orphan bool
		err := conn.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM gateway_a2a_push_pending b
WHERE b.access_authority IS NOT NULL AND NOT EXISTS (SELECT 1 FROM gateway_a2a_tasks t WHERE t.id=b.task_id))`).Scan(&orphan)
		if err == nil && orphan {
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
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var matched bool
	err = visitColdPushRows(ctx, tx, coldPendingPush+` AND b.task_id=? AND b.id=?`, func(got OfflinePushRecord) error {
		if got != expected || matched {
			return ErrConflict
		}
		matched = true
		return nil
	}, expected.Task, expected.ID)
	if err != nil {
		return err
	}
	if !matched {
		return ErrConflict
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM gateway_a2a_push_pending WHERE task_id=? AND id=? AND remote_id=?`, expected.Task, expected.ID, expected.RemoteID)
	if err := requireChange(res, err, ErrConflict); err != nil {
		return err
	}
	return tx.Commit()
}

const coldPendingPush = `SELECT t.endpoint,t.upstream_id,b.task_id,b.id,b.remote_id,b.access_authority,b.access_credential
FROM gateway_a2a_push_pending b LEFT JOIN gateway_a2a_tasks t ON t.id=b.task_id WHERE b.access_authority IS NOT NULL`

func visitColdPushRows(ctx context.Context, conn schemainit.Conn, q string, visit func(OfflinePushRecord) error, args ...any) error {
	rows, err := conn.QueryContext(ctx, q, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var r OfflinePushRecord
		if err := rows.Scan(&r.Endpoint, &r.UpstreamTask, &r.Task, &r.ID, &r.RemoteID, &r.AuthorityID, &r.CredentialID); err != nil {
			return err
		}
		if !r.valid() {
			return schemainit.ErrIncompatible
		}
		if err := visit(r); err != nil {
			return err
		}
	}
	return rows.Err()
}
