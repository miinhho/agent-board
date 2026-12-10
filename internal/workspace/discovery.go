package workspace

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// Summary describes a persisted binding without observing the provider.
type Summary struct {
	ID                string
	Image             string
	RecordedExpiresAt time.Time
	DeletionRecorded  bool
}

func (s *Service) List(ctx context.Context, actor identity.Actor, after string, limit int) ([]Summary, string, error) {
	if err := authorize(actor); err != nil {
		return nil, "", err
	}
	if limit == 0 {
		limit = 50
	}
	if limit < 1 || limit > 100 || len(after) > 255 || !safeText(after) {
		return nil, "", ErrInvalidArgument
	}
	return s.store.ListWorkspaces(ctx, actor, after, limit)
}

const listWorkspacesSQL = `SELECT id, image, expires_at FROM workspaces
	WHERE namespace = ? AND owner_id = ? AND id > ? AND NOT deleted AND provider_id <> ''
	ORDER BY id LIMIT ?`

var serverListWorkspacesSQL = serverSQL(listWorkspacesSQL)

func (s *SQLiteStore) ListWorkspaces(ctx context.Context, actor identity.Actor, after string, limit int) ([]Summary, string, error) {
	return listWorkspaces(ctx, s.db, listWorkspacesSQL, limit, actor.Namespace, actor.SubjectID, after)
}

func (s *ServerStore) ListWorkspaces(ctx context.Context, actor identity.Actor, after string, limit int) ([]Summary, string, error) {
	return listWorkspaces(ctx, s.db, serverListWorkspacesSQL[s.dialect], limit, []byte(actor.Namespace), []byte(actor.SubjectID), []byte(after))
}

func listWorkspaces(ctx context.Context, db *sql.DB, query string, limit int, namespace, owner, after any) ([]Summary, string, error) {
	rows, err := db.QueryContext(ctx, query, namespace, owner, after, limit+1)
	if err != nil {
		return nil, "", fmt.Errorf("list workspace bindings: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var page []Summary
	for rows.Next() {
		if len(page) == limit {
			return page, page[limit-1].ID, nil
		}
		var summary Summary
		var expires string
		if err := rows.Scan(&summary.ID, &summary.Image, &expires); err != nil {
			return nil, "", fmt.Errorf("read workspace summary: %w", err)
		}
		summary.RecordedExpiresAt, err = time.Parse(time.RFC3339Nano, expires)
		if err != nil {
			return nil, "", fmt.Errorf("read workspace expiration: %w", err)
		}
		page = append(page, summary)
	}
	return page, "", rows.Err()
}
