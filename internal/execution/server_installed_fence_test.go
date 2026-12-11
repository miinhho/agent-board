package execution

import (
	"context"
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
			due := clockTime(time.Now())
			worker.store.now = func() time.Time { return due }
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
			q := queries{conn: fence, driver: driver}
			var found string
			// Acquire independently of the mechanism used by writers. Both
			// writer implementations must serialize with this row lock.
			check(t, q.QueryRowContext(ctx, `SELECT namespace FROM execution_workload_assignment_namespaces WHERE namespace = ? FOR UPDATE`, q.value(testOwner.Namespace)).Scan(&found))
			switch source {
			case "manual":
				go func() {
					_, err := s.StartRun(ctx, testOwner, task.ID, "held", []byte("payload"))
					result <- err
				}()
			case "recurring":
				go func() { result <- s.scheduleOccurrences(ctx) }()
			case "inbox":
				close(continueCommit)
			}
			waitForLeaseClockBlock(t, ctx, holder.store, fence)
			// A Task-first implementation is blocked by the same fence, but
			// would have locked this Task already. Prove it did not.
			check(t, q.QueryRowContext(ctx, `SELECT id FROM execution_tasks WHERE id = ? FOR UPDATE SKIP LOCKED`, q.value(task.ID)).Scan(&found))
			check(t, reserveAssignmentWorkload(ctx, q, testOwner.Namespace, testOwner.SubjectID, "worker-b"))
			_, err = q.ExecContext(ctx, `UPDATE execution_workload_assignments SET workload_id = ?, revision = 2 WHERE namespace = ? AND owner_id = ?`,
				q.value("worker-b"), q.value(testOwner.Namespace), q.value(testOwner.SubjectID))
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
				check(t, s.scheduleOccurrences(ctx)) // Rechecking the same moment cannot create another Run.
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
