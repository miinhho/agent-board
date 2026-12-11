package agentboard

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Temporary creates a Workspace, calls use, then attempts deletion before
// returning. Cleanup has at most five seconds independent of ctx cancellation.
// If Create fails without an ID, it returns the original error; use operationID
// to reconcile or replay that creation. A cleanup failure is returned alongside
// any error from use (errors.Is and errors.As can inspect either).
func (w *Workspaces) Temporary(ctx context.Context, operationID string, options WorkspaceOptions, use func(context.Context, *Workspace) error) (err error) {
	space, err := w.Create(ctx, operationID, options)
	if err != nil {
		return err
	}
	id := space.ID
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if cleanupErr := w.Delete(cleanup, id); cleanupErr != nil {
			cleanupErr = fmt.Errorf("delete temporary workspace %q: %w", id, cleanupErr)
			if err == nil {
				err = cleanupErr
			} else {
				err = errors.Join(err, cleanupErr)
			}
		}
	}()
	return use(ctx, space)
}
