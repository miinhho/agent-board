package workspace

import (
	"context"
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
