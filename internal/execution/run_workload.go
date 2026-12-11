package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

// Selection and insertion share the SQLite write transaction or the installed
// server namespace fence, so assignment changes cannot interleave.
func runWorkloadForTask(ctx context.Context, q queries, task Task) (string, error) {
	if subscription := task.Spec.SignalSubscriptionID; subscription != "" {
		assignment, err := inboxAssignment(ctx, q, InboxBinding{TaskID: task.ID, Owner: task.Owner, Subscription: subscription})
		return assignment.WorkloadID, err
	}
	assignment, err := readWorkloadAssignment(ctx, q, task.Owner.Namespace, task.Owner.SubjectID)
	if err == nil && assignment.WorkloadID == "" {
		err = ErrAssignmentUnavailable
	}
	return assignment.WorkloadID, err
}

func (s *sqlStore) runWorkload(ctx context.Context, q queries, runID string) (string, error) {
	if !s.installed {
		return "", nil
	}
	var workload string
	err := q.QueryRowContext(ctx, `SELECT workload_id FROM execution_run_workloads WHERE run_id = ?`, q.value(runID)).Scan(&workload)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && workload == "") {
		return "", fmt.Errorf("installed Run missing a recorded workload: %w", schemainit.ErrIncompatible)
	}
	return workload, err
}

func verifyRunWorkloads(ctx context.Context, q queries) error {
	var missing bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM execution_runs r
		LEFT JOIN execution_run_workloads w ON w.run_id = r.id
		WHERE w.workload_id IS NULL OR w.workload_id = ?)`, q.value("")).Scan(&missing); err != nil {
		return err
	}
	if missing {
		return fmt.Errorf("installed Run missing a recorded workload: %w", schemainit.ErrIncompatible)
	}
	return nil
}
