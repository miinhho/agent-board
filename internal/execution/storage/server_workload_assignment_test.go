package storage

import (
	"context"
	"github.com/miinhho/agent-board/internal/execution"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

func TestServerWorkloadAssignments(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			fixture := func(t *testing.T) installedOpen {
				_, open := installedServerFixture(t, driver)
				return open
			}
			t.Run("restart_and_scope", func(t *testing.T) {
				testWorkloadAssignmentRestartAndScope(t, fixture(t))
			})
			t.Run("interleaved_writes", func(t *testing.T) {
				testWorkloadAssignmentInterleavedWrites(t, fixture(t))
			})
			t.Run("namespace_gate", func(t *testing.T) {
				testServerAssignmentNamespaceGate(t, fixture(t))
			})
			if driver == "mysql" {
				t.Run("malformed_index", testMySQLAssignmentFunctionalIndex)
			}
		})
	}
}

func testServerAssignmentNamespaceGate(t *testing.T, open installedOpen) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	connect := func() *WorkloadAssignmentStore {
		store, err := open(ctx)
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		return store
	}
	holder, worker := connect(), connect()
	other := testOwner
	other.Namespace = "another"
	operator := func(_ context.Context, actor identity.Actor) (bool, error) {
		return actor == testOwner || actor == other, nil
	}
	service, err := execution.NewWorkloadAssignmentService(worker, operator, func(context.Context, string, string, string) error { return nil })
	check(t, err)
	_, err = service.SetWorkloadAssignment(ctx, testOwner, execution.SetWorkloadAssignmentRequest{RequestID: "seed", OwnerID: "owner", WorkloadID: "worker-a", ExpectedRevision: new(execution.AssignmentRevision(0))})
	check(t, err)
	lock, err := holder.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = lock.Rollback() }()
	q := queries{conn: lock, driver: holder.driver}
	var namespace string
	check(t, q.QueryRowContext(ctx, `SELECT namespace FROM execution_workload_assignment_namespaces WHERE namespace = ? FOR UPDATE`,
		q.value(testOwner.Namespace)).Scan(&namespace))

	same := make(chan error, 1)
	go func() {
		_, err := service.SetWorkloadAssignment(ctx, testOwner, execution.SetWorkloadAssignmentRequest{RequestID: "same", OwnerID: "different-owner", WorkloadID: "worker-b", ExpectedRevision: new(execution.AssignmentRevision(0))})
		same <- err
	}()
	waitForLeaseClockBlock(t, ctx, holder.sqlStore, lock)
	independent, err := service.SetWorkloadAssignment(ctx, other, execution.SetWorkloadAssignmentRequest{RequestID: "other", OwnerID: "owner", WorkloadID: "worker-b", ExpectedRevision: new(execution.AssignmentRevision(0))})
	check(t, err)
	if independent.Assignment.Namespace != other.Namespace {
		t.Fatalf("other namespace did not commit while the first was locked: %+v", independent)
	}
	check(t, lock.Rollback())
	check(t, <-same)
}
func testMySQLAssignmentFunctionalIndex(t *testing.T) {
	for _, tc := range []struct {
		name      string
		published bool
	}{{"marker_absent", false}, {"marker_published", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dsn, open := installedServerFixture(t, "mysql")
			q := installedTestCatalog(t, "mysql", dsn)
			store, err := open(ctx)
			check(t, err)
			var task execution.Task
			if tc.published {
				s, assignments := installedServices(t, store, execution.Config{}, nil)
				setInstalledTestAssignment(t, assignments, "enroll", "worker-a", 0)
				task = makeTask(t, s, "signal", signalSpec())
				setInstalledTestAssignment(t, assignments, "rotate", "worker-b", 1)
			} else {
				// Reconstruct the empty tables left if installation stops before publication.
				for _, table := range []string{"execution_installed_format", "execution_workload_assignment_format", "execution_capacity"} {
					_, err := q.ExecContext(ctx, `DELETE FROM `+table)
					check(t, err)
				}
			}
			check(t, store.Close())
			var exactIndex string
			check(t, q.QueryRowContext(ctx, `SELECT index_name FROM information_schema.statistics
				WHERE `+assignmentMySQLCatalogScope+` AND table_name = 'execution_workload_assignments' AND non_unique = 0
				GROUP BY index_name HAVING GROUP_CONCAT(column_name ORDER BY seq_in_index SEPARATOR ',') = 'namespace,owner_hash'`).Scan(&exactIndex))
			_, err = q.ExecContext(ctx, "ALTER TABLE execution_workload_assignments DROP INDEX `"+strings.ReplaceAll(exactIndex, "`", "``")+
				"`, ADD UNIQUE INDEX malformed_owner (namespace, owner_hash, (revision + 0))")
			check(t, err)
			var totalParts, namedParts int
			check(t, q.QueryRowContext(ctx, `SELECT COUNT(*), COUNT(column_name) FROM information_schema.statistics
				WHERE `+assignmentMySQLCatalogScope+` AND table_name = 'execution_workload_assignments' AND index_name = 'malformed_owner'`).
				Scan(&totalParts, &namedParts))
			if totalParts != 3 || namedParts != 2 {
				t.Fatalf("fixture did not expose two named parts and a functional part: %d / %d", namedParts, totalParts)
			}

			type state struct {
				definition, pinnedWorkload          string
				assignment                          execution.WorkloadAssignment
				historical, receipts, pins, markers int
			}
			snapshot := func() state {
				t.Helper()
				var out state
				var table string
				check(t, q.QueryRowContext(ctx, `SHOW CREATE TABLE execution_workload_assignments`).Scan(&table, &out.definition))
				var err error
				out.assignment, err = readWorkloadAssignment(ctx, q, testOwner.Namespace, testOwner.SubjectID)
				check(t, err)
				check(t, q.QueryRowContext(ctx, `SELECT
					(SELECT COUNT(*) FROM execution_assignment_workload_owners),
					(SELECT COUNT(*) FROM execution_workload_assignment_receipts),
					(SELECT COUNT(*) FROM execution_task_inbox_consumers),
					(SELECT COUNT(*) FROM execution_workload_assignment_format),
					COALESCE((SELECT workload_id FROM execution_task_inbox_consumers WHERE task_id = ?), '')`, q.value(task.ID)).
					Scan(&out.historical, &out.receipts, &out.pins, &out.markers, &out.pinnedWorkload))
				return out
			}
			before := snapshot()
			if tc.published != (before.markers == 1) {
				t.Fatalf("fixture did not create expected marker state: %d", before.markers)
			}
			opened, err := open(ctx)
			if opened != nil {
				_ = opened.Close()
				t.Fatal("functional key part made an inexact unique index look valid")
			}
			wantError(t, err, schemainit.ErrIncompatible)
			if !strings.Contains(err.Error(), "invalid InnoDB layout for execution_workload_assignments") {
				t.Fatalf("installed opener did not reject the inexact assignment key: %v", err)
			}
			if after := snapshot(); after != before {
				t.Fatal("refused opening changed assignment schema or data")
			}
		})
	}
}
