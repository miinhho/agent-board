package execution

import (
	"context"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func openManagedTaskTest(t *testing.T, open openAssignmentStore, admit WorkloadAssignmentAdmission) (*WorkloadAssignmentStore, *Service, *WorkloadAssignmentService) {
	t.Helper()
	store, err := open(t.Context(), WorkloadAssignmentCutover{})
	check(t, err)
	t.Cleanup(func() { _ = store.Close() })
	tasks, assignments, err := NewManagedWorkloadAssignmentServices(t.Context(), store, Config{Runner: stoppingRunner{
		stop: func(identity.Actor, string, string) (bool, error) { return false, nil },
	}}, func(_ context.Context, actor identity.Actor) (bool, error) { return actor == testOwner, nil }, admit)
	check(t, err)
	return store, tasks, assignments
}

func TestManagedTaskSelectionSurvivesSQLiteRestart(t *testing.T) {
	checkManagedTaskSelectionAfterRestart(t, sqliteAssignmentFixture(t))
}

func TestManagedTaskSelectionSurvivesServerRestart(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			dsn := dbtest.DSN(t, driver)
			checkManagedTaskSelectionAfterRestart(t, func(ctx context.Context, cutover WorkloadAssignmentCutover) (*WorkloadAssignmentStore, error) {
				return OpenServerWithWorkloadAssignments(ctx, driver, dsn, cutover)
			})
		})
	}
}

func checkManagedTaskSelectionAfterRestart(t *testing.T, open openAssignmentStore) {
	t.Helper()
	ctx := t.Context()
	aUsable := true
	admit := func(_ context.Context, namespace, owner, workload string) error {
		usable := workload == "worker-b" || (workload == "worker-a" && aUsable)
		if namespace != testOwner.Namespace || owner != testOwner.SubjectID || !usable {
			return ErrAssignmentUnavailable
		}
		return nil
	}
	store, tasks, assignments := openManagedTaskTest(t, open, admit)
	request := SetWorkloadAssignmentRequest{RequestID: "initial", OwnerID: testOwner.SubjectID, WorkloadID: "worker-a", ExpectedRevision: new(AssignmentRevision(0))}
	_, err := assignments.SetWorkloadAssignment(ctx, testOwner, request)
	check(t, err)
	oldSpec := signalSpec()
	old := makeTask(t, tasks, "old", oldSpec)
	firstRun := makeRun(t, tasks, old, "cancel-me", nil)
	first := claimRun(t, tasks, firstRun.ID)
	if run, err := tasks.CancelRun(ctx, testOwner, firstRun.ID); err != nil || run.CommandStop != "pending" {
		t.Fatalf("cancel before rotation = %+v: %v", run, err)
	}
	activeRun := makeRun(t, tasks, old, "active", nil)
	active := claimRun(t, tasks, activeRun.ID)

	request.RequestID, request.WorkloadID, request.ExpectedRevision = "rotate", "worker-b", new(AssignmentRevision(1))
	rotation, err := assignments.SetWorkloadAssignment(ctx, testOwner, request)
	check(t, err)
	aUsable = false
	check(t, store.Close())
	store, tasks, assignments = openManagedTaskTest(t, open, admit)
	receipt, err := assignments.SetWorkloadAssignment(ctx, testOwner, request)
	check(t, err)
	if receipt != rotation || receipt.Assignment.WorkloadID != "worker-b" {
		t.Fatalf("rotation receipt after reopen = %+v; want %+v", receipt, rotation)
	}
	if replay := makeTask(t, tasks, "old", oldSpec); replay.ID != old.ID {
		t.Fatalf("old Task replay created %q instead of %q", replay.ID, old.ID)
	}
	if got := readRun(t, tasks, activeRun.ID); got.Status != RunRunning || got.ActiveAttemptID != active.Attempt.ID || got.TaskID != old.ID {
		t.Fatalf("active Run was redirected during rotation: %+v", got)
	}
	pending, stopAttemptID, err := tasks.store.CancelRun(ctx, testOwner, firstRun.ID)
	check(t, err)
	if pending.CommandStop != "pending" || stopAttemptID != first.Attempt.ID || pending.TaskID != old.ID {
		t.Fatalf("pending stop after reopen targeted %q: %+v", stopAttemptID, pending)
	}
	newSpec := signalSpec()
	newSpec.SignalSubscriptionID = "new-subscription"
	fresh := makeTask(t, tasks, "fresh", newSpec)
	for _, want := range []struct{ taskID, workload string }{{old.ID, "worker-a"}, {fresh.ID, "worker-b"}} {
		got, err := store.TaskInboxConsumer(ctx, testOwner, want.taskID)
		check(t, err)
		if got != want.workload {
			t.Fatalf("Task %q pins %q; want %q", want.taskID, got, want.workload)
		}
	}
}

func TestManagedTaskRechecksRotationAfterAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	arrived, release := make(chan struct{}), make(chan struct{})
	type createTaskKey struct{}
	admit := func(ctx context.Context, _, _, workload string) error {
		if ctx.Value(createTaskKey{}) == nil || workload != "worker-a" {
			return nil
		}
		close(arrived)
		select {
		case <-release:
			return ErrAssignmentUnavailable // The old target is no longer usable.
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	store, tasks, assignments := openManagedTaskTest(t, sqliteAssignmentFixture(t), admit)
	_, err := assignments.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{"initial", testOwner.SubjectID, "worker-a", new(AssignmentRevision(0))})
	check(t, err)
	type reservationResult struct {
		task Task
		err  error
	}
	result := make(chan reservationResult, 1)
	go func() {
		task, err := tasks.CreateTask(context.WithValue(ctx, createTaskKey{}, true), testOwner, "overlap", signalSpec())
		result <- reservationResult{task, err}
	}()
	select {
	case <-arrived:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = assignments.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{"rotate", testOwner.SubjectID, "worker-b", new(AssignmentRevision(1))})
	check(t, err)
	close(release)
	select {
	case outcome := <-result:
		check(t, outcome.err)
		pin, err := store.TaskInboxConsumer(ctx, testOwner, outcome.task.ID)
		check(t, err)
		if pin != "worker-b" {
			t.Fatalf("Task committed stale pin %q", pin)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
