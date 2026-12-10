package execution

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestServerWorkloadAssignments(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			fixture := func(t *testing.T) openAssignmentStore {
				dsn := dbtest.DSN(t, driver)
				return func(ctx context.Context, cutover WorkloadAssignmentCutover) (*WorkloadAssignmentStore, error) {
					return OpenServerWithWorkloadAssignments(ctx, driver, dsn, cutover)
				}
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
			t.Run("populated_cutover", func(t *testing.T) {
				testServerWorkloadAssignmentCutover(t, driver, dbtest.DSN(t, driver))
			})
			if driver == "mysql" {
				t.Run("malformed_index", testMySQLAssignmentFunctionalIndex)
			}
		})
	}
}

func testServerAssignmentNamespaceGate(t *testing.T, open openAssignmentStore) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	connect := func() *WorkloadAssignmentStore {
		store, err := open(ctx, WorkloadAssignmentCutover{})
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
	service, err := NewWorkloadAssignmentService(worker, operator, func(context.Context, string, string, string) error { return nil })
	check(t, err)
	_, err = service.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{"seed", "owner", "worker-a", new(AssignmentRevision(0))})
	check(t, err)
	lock, err := holder.store.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = lock.Rollback() }()
	q := queries{conn: lock, driver: holder.store.driver}
	var namespace string
	check(t, q.QueryRowContext(ctx, `SELECT namespace FROM execution_workload_assignment_namespaces WHERE namespace = ? FOR UPDATE`,
		q.value(testOwner.Namespace)).Scan(&namespace))

	same := make(chan error, 1)
	go func() {
		_, err := service.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{"same", "different-owner", "worker-b", new(AssignmentRevision(0))})
		same <- err
	}()
	waitForLeaseClockBlock(t, ctx, holder.store, lock)
	independent, err := service.SetWorkloadAssignment(ctx, other, SetWorkloadAssignmentRequest{"other", "owner", "worker-b", new(AssignmentRevision(0))})
	check(t, err)
	if independent.Assignment.Namespace != other.Namespace {
		t.Fatalf("other namespace did not commit while the first was locked: %+v", independent)
	}
	check(t, lock.Rollback())
	check(t, <-same)
}
func testServerWorkloadAssignmentCutover(t *testing.T, driver, dsn string) {
	ctx := t.Context()
	legacy, err := OpenServerStore(ctx, driver, dsn)
	check(t, err)
	t.Cleanup(func() { check(t, legacy.Close()) })
	q := legacy.(*sqlStore).queries
	old, err := NewService(legacy, Config{Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil })})
	check(t, err)
	prior := signalSpec()
	prior.SignalSubscriptionID = "registered"
	registered := makeTask(t, old, "registered", prior)
	prior.SignalSubscriptionID = "not-registered"
	notRegistered := makeTask(t, old, "not-registered", prior)
	run, err := old.StartRun(ctx, testOwner, registered.ID, "legacy", []byte("saved Run data"))
	check(t, err)
	drop := `DROP INDEX ` + taskDiscoveryIndex
	if driver == "mysql" {
		drop += ` ON execution_tasks`
	}
	_, err = q.ExecContext(ctx, drop)
	check(t, err)

	seed := WorkloadAssignmentSeed{testOwner.Namespace, testOwner.SubjectID, "worker-a"}
	operator := func(_ context.Context, actor identity.Actor) (bool, error) { return actor == testOwner, nil }
	admit := func(_ context.Context, namespace, owner, workload string) error {
		if namespace != seed.Namespace || owner == "" || workload == "" {
			return ErrAssignmentUnavailable
		}
		return nil
	}
	valid := WorkloadAssignmentCutover{Seeds: []WorkloadAssignmentSeed{seed}, Admit: admit}
	valid.LookupInboxConsumer = func(_ context.Context, namespace, subscription string) (string, bool, error) {
		if namespace != seed.Namespace {
			return "", false, ErrAssignmentUnavailable
		}
		if subscription == "registered" {
			return seed.WorkloadID, true, nil
		}
		return "", false, nil
	}
	open := func(cutover WorkloadAssignmentCutover) (*WorkloadAssignmentStore, error) {
		return OpenServerWithWorkloadAssignments(ctx, driver, dsn, cutover)
	}
	assertUnchanged := func(t *testing.T) {
		t.Helper()
		verifyServerAssignmentSchema(t, q, false)
	}
	refuse := func(t *testing.T, cutover WorkloadAssignmentCutover, cause error) {
		t.Helper()
		opened, err := open(cutover)
		if opened != nil {
			_ = opened.Close()
			t.Fatal("refused cutover returned a writable store")
		}
		wantError(t, err, ErrAssignmentCutover)
		wantError(t, err, cause)
		current, err := serverAssignmentCurrent(ctx, q)
		check(t, err)
		if current {
			t.Fatal("refused cutover stamped the schema ready")
		}
	}
	t.Run("unverified_sources", func(t *testing.T) {
		refuse(t, WorkloadAssignmentCutover{}, ErrAssignmentCutover)
		assertUnchanged(t)
		noLookup := valid
		noLookup.LookupInboxConsumer = nil
		refuse(t, noLookup, ErrAssignmentCutover)
		assertUnchanged(t)
		outage := errors.New("Inbox unavailable")
		for _, outcome := range []struct {
			worker string
			found  bool
			err    error
		}{{"wrong-owner", true, nil}, {"", false, outage}, {"incomplete-evidence", false, nil}} {
			unverified := valid
			unverified.LookupInboxConsumer = func(context.Context, string, string) (string, bool, error) {
				return outcome.worker, outcome.found, outcome.err
			}
			cause := ErrAssignmentCutover
			if outcome.err != nil {
				cause = outcome.err
			}
			refuse(t, unverified, cause)
			assertUnchanged(t)
		}
	})
	var late Task
	t.Run("source_recheck", func(t *testing.T) {
		changed := valid
		changed.LookupInboxConsumer = func(ctx context.Context, namespace, subscription string) (string, bool, error) {
			if late.ID == "" {
				prior.SignalSubscriptionID = "arrived-during-lookup"
				late = makeTask(t, old, "late", prior)
			}
			return valid.LookupInboxConsumer(ctx, namespace, subscription)
		}
		refuse(t, changed, ErrAssignmentCutover)
		assertUnchanged(t)
	})
	check(t, legacy.Close())
	// Observe the catalog through a second base pool without repairing the optional index.
	examiner, err := openServerStore(ctx, driver, dsn, nil)
	check(t, err)
	t.Cleanup(func() { check(t, examiner.Close()) })
	q = examiner.queries
	t.Run("failed_backfill", func(t *testing.T) {
		duplicate := valid
		duplicate.Seeds = []WorkloadAssignmentSeed{seed, {seed.Namespace, "different-owner", seed.WorkloadID}}
		refuse(t, duplicate, ErrAssignmentUnavailable)
		if driver == "postgres" {
			assertUnchanged(t)
			return
		}
		// MySQL DDL already committed, but the seeded rows, pins and stamp were one failed transaction.
		verifyServerAssignmentSchema(t, q, true)
		for _, table := range []string{"execution_assignment_workload_owners", "execution_workload_assignments", "execution_task_inbox_consumers"} {
			var records int
			check(t, q.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&records))
			if records != 0 {
				t.Fatalf("partial backfill leaked %s rows: %d", table, records)
			}
		}
		_, err := q.ExecContext(ctx, `ALTER TABLE execution_workload_assignment_namespaces ENGINE=MEMORY`)
		check(t, err)
		refuse(t, valid, ErrAssignmentCutover)
		_, err = q.ExecContext(ctx, `ALTER TABLE execution_workload_assignment_namespaces ENGINE=InnoDB`)
		check(t, err)
		_, err = q.ExecContext(ctx, `ALTER TABLE execution_workload_assignment_namespaces MODIFY namespace VARCHAR(63) NOT NULL`)
		check(t, err)
		refuse(t, valid, ErrAssignmentCutover)
		_, err = q.ExecContext(ctx, `ALTER TABLE execution_workload_assignment_namespaces MODIFY namespace VARBINARY(63) NOT NULL`)
		check(t, err)
	})
	t.Run("validated_restart", func(t *testing.T) {
		store, err := open(valid)
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		verifyServerAssignmentSchema(t, q, true)
		service, err := NewWorkloadAssignmentService(store, operator, admit)
		check(t, err)
		// Native index keys use full-byte digests, not an identity prefix, case folding, or padding.
		long := strings.Repeat("合", 1100)
		rotation := SetWorkloadAssignmentRequest{long + " request ", seed.OwnerID, long + " Worker ", new(AssignmentRevision(1))}
		receipt, err := service.SetWorkloadAssignment(ctx, testOwner, rotation)
		check(t, err)
		if receipt.Assignment.Revision != 2 || receipt.Assignment.WorkloadID != rotation.WorkloadID {
			t.Fatal("native store changed the exact workload reference")
		}
		for _, ownerID := range []string{long + "Owner", long + "owner"} {
			_, err = service.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{ownerID, ownerID, ownerID, new(AssignmentRevision(0))})
			check(t, err)
		}
		check(t, store.Close())
		store, err = open(WorkloadAssignmentCutover{})
		check(t, err)
		service, err = NewWorkloadAssignmentService(store, operator, func(context.Context, string, string, string) error { return ErrAssignmentUnavailable })
		check(t, err)
		replayed, err := service.SetWorkloadAssignment(ctx, testOwner, rotation)
		check(t, err)
		if replayed != receipt {
			t.Fatal("reopened native store lost the original receipt")
		}
		for _, task := range []Task{registered, notRegistered, late} {
			actual, err := store.TaskInboxConsumer(ctx, testOwner, task.ID)
			check(t, err)
			if actual != seed.WorkloadID {
				t.Fatalf("cutover or rotation redirected Task %q to %q", task.ID, actual)
			}
		}
		unrelated := testOwner
		unrelated.SubjectID += "-unrelated"
		_, err = store.TaskInboxConsumer(ctx, unrelated, registered.ID)
		wantError(t, err, ErrNotFound)
		reopened, err := store.store.GetRun(ctx, testOwner, run.ID)
		check(t, err)
		if reopened.TaskID != registered.ID || string(reopened.Input) != "saved Run data" {
			t.Fatal("cutover changed the existing Run")
		}
	})
}

func testMySQLAssignmentFunctionalIndex(t *testing.T) {
	for _, tc := range []struct {
		name      string
		published bool
	}{{"marker_absent", false}, {"marker_published", true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dsn := dbtest.DSN(t, "mysql")
			legacy, err := OpenServerStore(ctx, "mysql", dsn)
			check(t, err)
			t.Cleanup(func() { check(t, legacy.Close()) })
			q := legacy.(*sqlStore).queries
			old, err := NewService(legacy, Config{Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil })})
			check(t, err)
			legacyTask := makeTask(t, old, "legacy", signalSpec())
			seed := WorkloadAssignmentSeed{testOwner.Namespace, testOwner.SubjectID, "worker-a"}
			admit := func(context.Context, string, string, string) error { return nil }
			cutover := WorkloadAssignmentCutover{
				Seeds: []WorkloadAssignmentSeed{seed},
				Admit: admit,
				LookupInboxConsumer: func(_ context.Context, namespace, subscription string) (string, bool, error) {
					if namespace != seed.Namespace || subscription != legacyTask.Spec.SignalSubscriptionID {
						return "", false, ErrAssignmentUnavailable
					}
					return seed.WorkloadID, true, nil
				},
			}
			if tc.published {
				store, err := OpenServerWithWorkloadAssignments(ctx, "mysql", dsn, cutover)
				check(t, err)
				service, err := NewWorkloadAssignmentService(store, func(_ context.Context, actor identity.Actor) (bool, error) {
					return actor == testOwner, nil
				}, admit)
				check(t, err)
				_, err = service.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{
					"rotate", seed.OwnerID, "worker-b", new(AssignmentRevision(1)),
				})
				check(t, err)
				check(t, store.Close())
			} else {
				// Model an interrupted MySQL upgrade with committed DDL but no completion row.
				check(t, execServerSchema(ctx, q, mysqlAssignmentSchema))
			}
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
				assignment                          WorkloadAssignment
				historical, receipts, pins, markers int
			}
			snapshot := func() state {
				t.Helper()
				var out state
				var table string
				check(t, q.QueryRowContext(ctx, `SHOW CREATE TABLE execution_workload_assignments`).Scan(&table, &out.definition))
				var err error
				out.assignment, err = readWorkloadAssignment(ctx, q, seed.Namespace, seed.OwnerID)
				check(t, err)
				check(t, q.QueryRowContext(ctx, `SELECT
					(SELECT COUNT(*) FROM execution_assignment_workload_owners),
					(SELECT COUNT(*) FROM execution_workload_assignment_receipts),
					(SELECT COUNT(*) FROM execution_task_inbox_consumers),
					(SELECT COUNT(*) FROM execution_workload_assignment_format),
					COALESCE((SELECT workload_id FROM execution_task_inbox_consumers WHERE task_id = ?), '')`, q.value(legacyTask.ID)).
					Scan(&out.historical, &out.receipts, &out.pins, &out.markers, &out.pinnedWorkload))
				return out
			}
			before := snapshot()
			if tc.published != (before.markers == 1) {
				t.Fatalf("fixture did not create expected marker state: %d", before.markers)
			}
			opened, err := OpenServerWithWorkloadAssignments(ctx, "mysql", dsn, cutover)
			if opened != nil {
				_ = opened.Close()
				t.Fatal("functional key part made an inexact unique index look valid")
			}
			wantError(t, err, ErrAssignmentCutover)
			if !strings.Contains(err.Error(), "missing exact key in execution_workload_assignments") {
				t.Fatalf("cutover did not reject the inexact assignment key: %v", err)
			}
			if after := snapshot(); after != before {
				t.Fatal("refused opening changed assignment schema or data")
			}
		})
	}
}

func verifyServerAssignmentSchema(t *testing.T, q queries, present bool) {
	t.Helper()
	ctx := t.Context()
	catalog, index := `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema()`,
		`SELECT EXISTS(SELECT 1 FROM pg_catalog.pg_indexes WHERE schemaname = current_schema() AND indexname = ?)`
	if q.driver == "mysql" {
		catalog = `SELECT COUNT(*) FROM information_schema.tables WHERE ` + assignmentMySQLCatalogScope
		index = `SELECT EXISTS(SELECT 1 FROM information_schema.statistics WHERE ` + assignmentMySQLCatalogScope + ` AND index_name = ?)`
	}
	var found int
	check(t, q.QueryRowContext(ctx, catalog+` AND table_name IN (
		'execution_workload_assignment_namespaces', 'execution_assignment_workload_owners', 'execution_workload_assignments',
		'execution_workload_assignment_receipts', 'execution_task_inbox_consumers', 'execution_workload_assignment_format')`).Scan(&found))
	var indexed bool
	check(t, q.QueryRowContext(ctx, index, taskDiscoveryIndex).Scan(&indexed))
	if (!present && found != 0) || (present && found != 6) || indexed != present {
		t.Fatalf("managed tables=%d and discovery index=%v, expected complete presence=%v", found, indexed, present)
	}
}
