package execution

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"
)

func testInstalledServerFences(t *testing.T, driver string) {
	for _, source := range []string{"manual", "recurring", "inbox"} {
		t.Run(source, func(t *testing.T) {
			_, open := installedServerFixture(t, driver)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			holder, err := open(ctx)
			check(t, err)
			defer func() { check(t, holder.Close()) }()
			worker, err := open(ctx)
			check(t, err)
			defer func() { check(t, worker.Close()) }()
			due := ClockTime(time.Now())
			worker.store.setClock(func() time.Time { return due })
			var delivery Delivery
			beforeCommit, continueCommit := make(chan struct{}), make(chan struct{})
			gateDecode := true
			var acks int
			cfg := Config{
				DecodeSignal: func(d Delivery) (Signal, error) {
					if !gateDecode {
						return decodeEvent(d)
					}
					close(beforeCommit)
					select {
					case <-continueCommit:
						return decodeEvent(d)
					case <-ctx.Done():
						return Signal{}, ctx.Err()
					}
				},
				ManagedInboxFor: func(context.Context, InboxBinding, string) (ManagedInboxConsumer, error) {
					return ManagedInboxConsumer{
						Inbox: &oneDelivery{delivery: delivery, ack: func(Lease) error { acks++; return nil }},
						Admit: func(context.Context) error { return nil },
					}, nil
				},
			}
			s, assignments := installedServices(t, worker, cfg, nil)
			setInstalledTestAssignment(t, assignments, "seed", "worker-a", 0)
			taskSpec := spec()
			switch source {
			case "recurring":
				taskSpec.Schedule = Schedule{Kind: ScheduleRecurring, At: due, Every: time.Minute}
			case "inbox":
				taskSpec = signalSpec()
				taskSpec.Schedule.Kind = ScheduleEvent
			}
			task := makeTask(t, s, source, taskSpec)
			delivery = event(task, "lease-message")
			result := make(chan error, 1)
			if source == "inbox" {
				go func() { result <- s.consumeManagedInbox(ctx, bindingForTask(task)) }()
				select {
				case <-beforeCommit:
				case err := <-result:
					t.Fatalf("Inbox did not reach the commit fence: %v", err)
				case <-ctx.Done():
					t.Fatal("Inbox did not claim the delivery")
				}
			}
			fence, err := holder.store.db.BeginTx(ctx, nil)
			check(t, err)
			defer func() { _ = fence.Rollback() }()
			q := func(stmt string, args ...any) *sql.Row {
				if driver == "postgres" {
					stmt = strings.Replace(stmt, "?", "$1", 1)
				}
				return fence.QueryRowContext(ctx, stmt, args...)
			}
			var found string
			// Acquire independently of the mechanism used by writers. Both
			// writer implementations must serialize with this row lock.
			check(t, q(`SELECT namespace FROM execution_workload_assignment_namespaces WHERE namespace = ? FOR UPDATE`, []byte(testOwner.Namespace)).Scan(&found))
			switch source {
			case "manual":
				go func() {
					_, err := s.StartRun(ctx, testOwner, task.ID, "held", []byte("payload"))
					result <- err
				}()
			case "recurring":
				go func() { result <- s.scheduleOccurrences(ctx, time.Time{}) }()
			case "inbox":
				close(continueCommit)
			}
			waitForInstalledFenceBlock(t, ctx, driver, holder.store.db, fence)
			// A Task-first implementation is blocked by the same fence, but
			// would have locked this Task already. Prove it did not.
			check(t, q(`SELECT id FROM execution_tasks WHERE id = ? FOR UPDATE SKIP LOCKED`, []byte(task.ID)).Scan(&found))
			args := []any{[]byte(testOwner.Namespace), []byte("worker-b"), []byte(testOwner.SubjectID)}
			insert, update := "INSERT INTO execution_assignment_workload_owners (namespace, workload_id, owner_id) VALUES (?, ?, ?)",
				"UPDATE execution_workload_assignments SET workload_id = ?, revision = 2 WHERE namespace = ? AND owner_id = ?"
			if driver == "postgres" {
				insert = "INSERT INTO execution_assignment_workload_owners (namespace, workload_id, owner_id) VALUES ($1, $2, $3)"
				update = "UPDATE execution_workload_assignments SET workload_id = $1, revision = 2 WHERE namespace = $2 AND owner_id = $3"
			}
			_, err = fence.ExecContext(ctx, insert, args...)
			check(t, err)
			_, err = fence.ExecContext(ctx, update, args[1], args[0], args[2])
			check(t, err)
			check(t, fence.Commit())
			if source == "inbox" {
				wantError(t, <-result, ErrAssignmentUnavailable)
				runs, err := s.ListRuns(ctx, testOwner, task.ID)
				check(t, err)
				if acks != 0 || len(runs) != 0 {
					t.Fatalf("stale Inbox claim committed or ACKed: %d ACKs, %+v", acks, runs)
				}
				// Restore the bound assignment and redeliver. The accepted
				// delivery and its replay must commit exactly one pinned Run.
				gateDecode = false
				setInstalledTestAssignment(t, assignments, "restore-a", "worker-a", 2)
				check(t, s.consumeManagedInbox(ctx, bindingForTask(task)))
				delivery.Token = "new-lease"
				check(t, s.consumeManagedInbox(ctx, bindingForTask(task)))
				runs, err = s.ListRuns(ctx, testOwner, task.ID)
				check(t, err)
				if acks != 2 || len(runs) != 1 {
					t.Fatalf("Inbox replay did not retain one Run: %d ACKs, %+v", acks, runs)
				}
				if in := claimRun(t, s, runs[0].ID); in.WorkloadID != "worker-a" {
					t.Fatalf("event Run lost its exact Inbox workload: %+v", in)
				}
				return
			}
			check(t, <-result)
			if source == "recurring" {
				check(t, s.scheduleOccurrences(ctx, time.Time{})) // Rechecking the same moment cannot create another Run.
			}
			runs, err := s.ListRuns(ctx, testOwner, task.ID)
			check(t, err)
			if len(runs) != 1 {
				t.Fatalf("expected exactly one Run after fence release: %+v", runs)
			}
			if in := claimRun(t, s, runs[0].ID); in.WorkloadID != "worker-b" {
				t.Fatalf("Run was not pinned to the newly committed assignment: %+v", in)
			}
		})
	}
}

func TestInstalledServerNamespaceFences(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) { testInstalledServerFences(t, driver) })
	}
}
func waitForInstalledFenceBlock(t *testing.T, ctx context.Context, driver string, db *sql.DB, lock *sql.Tx) {
	t.Helper()
	pidQuery := `SELECT pg_backend_pid()`
	waitQuery := `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1 = ANY(pg_blocking_pids(pid)))`
	if driver == "mysql" {
		pidQuery = `SELECT CONNECTION_ID()`
		waitQuery = `SELECT EXISTS(SELECT 1 FROM performance_schema.data_lock_waits w JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID WHERE t.PROCESSLIST_ID=?)`
	}
	var blocker int
	check(t, lock.QueryRowContext(ctx, pidQuery).Scan(&blocker))
	for {
		var blocked bool
		check(t, db.QueryRowContext(ctx, waitQuery, blocker).Scan(&blocked))
		if blocked {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("server never observed the lock wait")
		case <-time.After(5 * time.Millisecond):
		}
	}
}
