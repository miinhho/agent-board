package execution

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
)

//go:embed schema/sqlite_workload_assignment.sql
var sqliteAssignmentSchema string

// OpenSQLiteWithWorkloadAssignments opts into the managed schema. Old writers
// must be stopped before cutover; they don't pin Task consumers. A completed
// cutover never imports seeds or consults the old Inbox mapping again.
func OpenSQLiteWithWorkloadAssignments(ctx context.Context, path string, cutover WorkloadAssignmentCutover) (*WorkloadAssignmentStore, error) {
	base, err := openSQLiteStore(ctx, path)
	if err != nil {
		return nil, err
	}
	if err := upgradeSQLiteWorkloadAssignments(ctx, base, cutover); err != nil {
		return nil, errors.Join(fmt.Errorf("upgrade Execution workload assignments: %w", err), base.Close())
	}
	return &WorkloadAssignmentStore{store: base}, nil
}

func upgradeSQLiteWorkloadAssignments(ctx context.Context, store *sqlStore, cutover WorkloadAssignmentCutover) error {
	current, err := sqliteAssignmentCurrent(ctx, store.queries)
	if err != nil {
		return err
	}
	if current {
		return ensureTaskDiscoveryIndex(ctx, store.queries)
	}
	plan, err := prepareAssignmentCutover(ctx, store.queries, cutover)
	if err != nil {
		return err
	}
	return store.write(ctx, func(q queries) error {
		if current, err := sqliteAssignmentCurrent(ctx, q); current || err != nil {
			return err
		}
		if err := plan.checkTasks(ctx, q, unlockedAssignmentTasks); err != nil {
			return err
		}
		if err := ensureTaskDiscoveryIndex(ctx, q); err != nil {
			return err
		}
		if _, err := q.ExecContext(ctx, sqliteAssignmentSchema); err != nil {
			return err
		}
		return plan.commit(ctx, q)
	})
}

func sqliteAssignmentCurrent(ctx context.Context, q queries) (bool, error) {
	return assignmentFormatCurrent(ctx, q, `SELECT EXISTS(SELECT 1 FROM sqlite_schema
		WHERE type = 'table' AND name = 'execution_workload_assignment_format')`)
}
