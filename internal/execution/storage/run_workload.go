package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/miinhho/agent-board/internal/execution"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

// Selection and insertion share the SQLite write transaction or the installed
// server namespace fence, so assignment changes cannot interleave.
func runWorkloadForTask(ctx context.Context, q queries, task execution.Task) (string, error) {
	if subscription := task.Spec.SignalSubscriptionID; subscription != "" {
		assignment, err := inboxAssignment(ctx, q, execution.InboxBinding{TaskID: task.ID, Owner: task.Owner, Subscription: subscription})
		return assignment.WorkloadID, err
	}
	assignment, err := readWorkloadAssignment(ctx, q, task.Owner.Namespace, task.Owner.SubjectID)
	if err == nil && assignment.WorkloadID == "" {
		err = execution.ErrAssignmentUnavailable
	}
	return assignment.WorkloadID, err
}

func (s *sqlStore) runWorkload(ctx context.Context, q queries, runID string) (string, error) {
	if !s.installed {
		return "", nil
	}
	var workload string
	err := q.one(ctx, qRunWorkload, q.value(runID)).Scan(&workload)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && workload == "") {
		return "", fmt.Errorf("installed Run missing a recorded workload: %w", schemainit.ErrIncompatible)
	}
	return workload, err
}

func verifyRunWorkloads(ctx context.Context, q queries) error {
	var missing bool
	if err := q.one(ctx, qHasMissingRunWorkloads, q.value("")).Scan(&missing); err != nil {
		return err
	}
	if missing {
		return fmt.Errorf("installed Run missing a recorded workload: %w", schemainit.ErrIncompatible)
	}
	return nil
}
