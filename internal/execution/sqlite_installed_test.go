package execution

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

type installedTestRunner struct {
	programFunc
	stop func(CommandStopClaim) (bool, error)
}

func (r installedTestRunner) StopClaim(_ context.Context, claim CommandStopClaim) (bool, error) {
	return r.stop(claim)
}

func installedServices(t *testing.T, store *WorkloadAssignmentStore, cfg Config, admit WorkloadAssignmentAdmission) (*Service, *WorkloadAssignmentService) {
	t.Helper()
	if cfg.Runner == nil {
		cfg.Runner = installedTestRunner{}
	}
	if admit == nil {
		admit = func(context.Context, string, string, string) error { return nil }
	}
	s, assignments, err := NewManagedWorkloadAssignmentServices(t.Context(), store, cfg,
		func(_ context.Context, actor identity.Actor) (bool, error) { return actor == testOwner, nil }, admit)
	check(t, err)
	return s, assignments
}

func setInstalledTestAssignment(t *testing.T, assignments *WorkloadAssignmentService, key, workload string, revision AssignmentRevision) {
	t.Helper()
	_, err := assignments.SetWorkloadAssignment(t.Context(), testOwner, SetWorkloadAssignmentRequest{
		RequestID: key, OwnerID: testOwner.SubjectID, WorkloadID: workload, ExpectedRevision: &revision,
	})
	check(t, err)
}

func TestInstalledSQLitePinsAllRunOrigins(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "installed.db")
	store, err := OpenInstalledSQLite(ctx, path)
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	now := clockTime(time.Now())
	store.store.now = func() time.Time { return now }
	var delivery Delivery
	var boundWorkload string
	var acks int
	cfg := Config{
		DecodeSignal: decodeEvent,
		ManagedInboxFor: func(_ context.Context, _ InboxBinding, workload string) (ManagedInboxConsumer, error) {
			boundWorkload = workload
			inbox := &oneDelivery{delivery: delivery, ack: func(lease Lease) error {
				if lease != delivery.Lease {
					t.Errorf("ack used lease %+v, want %+v", lease, delivery.Lease)
				}
				acks++
				return nil
			}}
			return ManagedInboxConsumer{Inbox: inbox, Admit: func(context.Context) error { return nil }}, nil
		},
	}
	s, assignments := installedServices(t, store, cfg, nil)
	setInstalledTestAssignment(t, assignments, "enroll-a", "worker-a", 0)

	immediateSpec := spec()
	immediateSpec.Schedule.Kind = ScheduleImmediate
	immediate := makeTask(t, s, "immediate", immediateSpec)
	onceSpec := signalSpec()
	onceSpec.SignalSubscriptionID = "once-subscription"
	onceSpec.Schedule = Schedule{Kind: ScheduleOnce, At: now.Add(time.Second)}
	once := makeTask(t, s, "once", onceSpec)
	plain := makeTask(t, s, "manual", spec())
	manual := makeRun(t, s, plain, "original", []byte("input"))
	recurringSpec := spec()
	recurringSpec.Schedule = Schedule{Kind: ScheduleRecurring, At: now, Every: 10 * time.Second}
	recurring := makeTask(t, s, "compatible", recurringSpec)
	incompatibleSpec := signalSpec()
	incompatibleSpec.Schedule = Schedule{Kind: ScheduleRecurring, At: now.Add(9 * time.Second), Every: 10 * time.Second}
	incompatible := makeTask(t, s, "incompatible", incompatibleSpec)
	check(t, s.scheduleOccurrences(ctx))
	boundSpec := signalSpec()
	boundSpec.SignalSubscriptionID = "event-a"
	boundSpec.Schedule.Kind = ScheduleEvent
	bound := makeTask(t, s, "event", boundSpec)
	boundManual := makeRun(t, s, bound, "original", nil)
	delivery = event(bound, "message-a")
	check(t, s.consumeManagedInbox(ctx, bindingForTask(bound)))
	if boundWorkload != "worker-a" || acks != 1 {
		t.Fatalf("A poll selected %q and acknowledged %d times", boundWorkload, acks)
	}
	runs, err := s.ListRuns(ctx, testOwner, bound.ID)
	check(t, err)
	if len(runs) != 2 {
		t.Fatalf("manual and event Runs = %+v", runs)
	}

	setInstalledTestAssignment(t, assignments, "rotate-b", "worker-b", 1)
	if replay := makeRun(t, s, plain, "original", []byte("input")); replay.ID != manual.ID {
		t.Fatalf("manual replay changed Run: %+v", replay)
	}
	if replay := makeRun(t, s, bound, "original", nil); replay.ID != boundManual.ID {
		t.Fatalf("incompatible Task hid exact replay: %+v", replay)
	}
	_, err = s.StartRun(ctx, testOwner, bound.ID, "fresh", nil)
	wantError(t, err, ErrAssignmentUnavailable)
	boundWorkload = ""
	wantError(t, s.consumeManagedInbox(ctx, bindingForTask(bound)), ErrAssignmentUnavailable)
	if boundWorkload != "" || acks != 1 {
		t.Fatal("an incompatible subscription reached the Inbox")
	}
	fresh := makeRun(t, s, plain, "fresh", nil)
	freshEventSpec := boundSpec
	freshEventSpec.SignalSubscriptionID = "event-b"
	freshEvent := makeTask(t, s, "fresh-event", freshEventSpec)
	delivery = event(freshEvent, "message-b")
	check(t, s.consumeManagedInbox(ctx, bindingForTask(freshEvent)))
	if boundWorkload != "worker-b" || acks != 2 {
		t.Fatalf("B poll selected %q and acknowledged %d total messages", boundWorkload, acks)
	}

	want := map[string]string{
		immediate.InitialRunID: "worker-a", once.InitialRunID: "worker-a", manual.ID: "worker-a", fresh.ID: "worker-b",
	}
	for _, run := range runs {
		want[run.ID] = "worker-a"
	}
	for _, task := range []Task{recurring, freshEvent} {
		created, err := s.ListRuns(ctx, testOwner, task.ID)
		check(t, err)
		if len(created) != 1 {
			t.Fatalf("Task %q should have created exactly one Run: %+v", task.ID, created)
		}
		workload := "worker-a"
		if task.ID == freshEvent.ID {
			workload = "worker-b"
		}
		want[created[0].ID] = workload
	}
	now = now.Add(time.Second)
	for range len(want) {
		claim, err := s.claim(ctx)
		check(t, err)
		expected := want[claim.Run.ID]
		if expected == "" || claim.WorkloadID != expected {
			t.Fatalf("claim %q from Task %q used %q, expected %q", claim.Run.ID, claim.Run.TaskID, claim.WorkloadID, expected)
		}
		delete(want, claim.Run.ID)
		check(t, s.finishProgram(ctx, claim.AttemptInput, Outcome{}, nil))
	}

	// The incompatible occurrence sorts first. It must not roll back the
	// healthy Task's occurrence and must move to its original next slot.
	now = now.Add(9 * time.Second)
	_, err = store.store.ExecContext(ctx, `CREATE TRIGGER reject_run_pin BEFORE INSERT ON execution_run_workloads
		BEGIN SELECT RAISE(ABORT, 'pin write failed'); END`)
	check(t, err)
	if err := s.scheduleOccurrences(ctx); err == nil {
		t.Fatal("scheduler swallowed a storage failure as an inadmissible occurrence")
	}
	_, err = store.store.ExecContext(ctx, `DROP TRIGGER reject_run_pin`)
	check(t, err)
	check(t, s.scheduleOccurrences(ctx))
	scheduled, err := s.claim(ctx)
	check(t, err)
	if scheduled.Run.TaskID != recurring.ID || scheduled.WorkloadID != "worker-b" {
		t.Fatalf("healthy recurrence did not launch under B: %+v", scheduled)
	}
	check(t, s.finishProgram(ctx, scheduled.AttemptInput, Outcome{}, nil))
	badRuns, err := s.ListRuns(ctx, testOwner, incompatible.ID)
	check(t, err)
	if len(badRuns) != 0 {
		t.Fatalf("incompatible occurrence created a Run: %+v", badRuns)
	}
	setInstalledTestAssignment(t, assignments, "restore-a", "worker-a", 2)
	check(t, s.scheduleOccurrences(ctx))
	claim, err := s.claim(ctx)
	check(t, err)
	if claim.Attempt.ID != "" {
		t.Fatal("the skipped occurrence was resurrected instead of advancing its cadence")
	}
	now = now.Add(9 * time.Second)
	check(t, s.scheduleOccurrences(ctx))
	claim, err = s.claim(ctx)
	check(t, err)
	if claim.Run.TaskID != incompatible.ID || claim.WorkloadID != "worker-a" || !claim.Run.ReadyAt.Equal(now) {
		t.Fatalf("restored recurrence did not use its original next slot: %+v", claim)
	}
	check(t, s.finishProgram(ctx, claim.AttemptInput, Outcome{}, nil))
	_, err = assignments.ClearWorkloadAssignment(ctx, testOwner, ClearWorkloadAssignmentRequest{
		RequestID: "clear", OwnerID: testOwner.SubjectID, ExpectedRevision: new(AssignmentRevision(3)),
	})
	check(t, err)
	_, err = s.StartRun(ctx, testOwner, plain.ID, "no-assignment", nil)
	wantError(t, err, ErrAssignmentUnavailable)
	if replay := makeRun(t, s, plain, "original", []byte("input")); replay.ID != manual.ID {
		t.Fatalf("removing assignment hid exact replay: %+v", replay)
	}
}

func TestInstalledSQLiteInitialRunUsesRevisionAdmittedForTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	store, err := OpenInstalledSQLite(ctx, filepath.Join(t.TempDir(), "installed.db"))
	check(t, err)
	defer func() { check(t, store.Close()) }()
	type createTaskKey struct{}
	var assignments *WorkloadAssignmentService
	s, assignments := installedServices(t, store, Config{}, func(call context.Context, _, _, workload string) error {
		if call.Value(createTaskKey{}) == nil || workload != "worker-a" {
			return nil
		}
		_, err := assignments.SetWorkloadAssignment(ctx, testOwner, SetWorkloadAssignmentRequest{
			RequestID: "rotate-b", OwnerID: testOwner.SubjectID, WorkloadID: "worker-b", ExpectedRevision: new(AssignmentRevision(1)),
		})
		check(t, err)
		return ErrAssignmentUnavailable
	})
	setInstalledTestAssignment(t, assignments, "enroll-a", "worker-a", 0)
	taskSpec := signalSpec()
	taskSpec.Schedule.Kind = ScheduleImmediate
	task, err := s.CreateTask(context.WithValue(ctx, createTaskKey{}, true), testOwner, "rotate-during-admission", taskSpec)
	check(t, err)
	consumer, err := store.TaskInboxConsumer(ctx, testOwner, task.ID)
	check(t, err)
	in := claimRun(t, s, task.InitialRunID)
	if consumer != "worker-b" || in.WorkloadID != "worker-b" {
		t.Fatalf("Task consumer %q and initial Run workload %q did not use admitted revision B", consumer, in.WorkloadID)
	}
}

func TestInstalledSQLiteResumeAndAdmissionRetryKeepWorkload(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "installed.db")
	store, err := OpenInstalledSQLite(ctx, path)
	check(t, err)
	now := clockTime(time.Now())
	store.store.now = func() time.Time { return now }
	var delivery Delivery
	var signal Signal
	cfg := Config{
		DecodeSignal: func(Delivery) (Signal, error) { return signal, nil },
		ManagedInboxFor: func(context.Context, InboxBinding, string) (ManagedInboxConsumer, error) {
			return ManagedInboxConsumer{
				Inbox: &oneDelivery{delivery: delivery, ack: func(Lease) error { return nil }},
				Admit: func(context.Context) error { return nil },
			}, nil
		},
	}
	s, assignments := installedServices(t, store, cfg, nil)
	setInstalledTestAssignment(t, assignments, "enroll-a", "worker-a", 0)
	task := makeTask(t, s, "waiting", signalSpec())
	run := makeRun(t, s, task, "start", nil)
	first := claimRun(t, s, run.ID)
	check(t, s.PrepareWait(ctx, testOwner, run.ID, first.Attempt.ID, "ready"))
	check(t, s.ParkAttempt(ctx, testOwner, run.ID, first.Attempt.ID, "ready"))
	delivery = event(task, "wake")
	signal = Signal{RunID: run.ID, WaitKey: "ready", Payload: []byte("payload")}
	check(t, s.consumeManagedInbox(ctx, bindingForTask(task)))
	setInstalledTestAssignment(t, assignments, "rotate-b", "worker-b", 1)
	check(t, store.Close())

	store, err = OpenInstalledSQLite(ctx, path)
	check(t, err)
	defer func() { check(t, store.Close()) }()
	store.store.now = func() time.Time { return now }
	s, _ = installedServices(t, store, cfg, nil)
	resumed := claimRun(t, s, run.ID)
	if resumed.WorkloadID != "worker-a" || resumed.Attempt.Number != 2 || !bytes.Equal(resumed.Run.Signal, signal.Payload) {
		t.Fatalf("resumed attempt lost its original lineage or signal: %+v", resumed)
	}
	check(t, s.finishProgram(ctx, resumed, Outcome{}, notSubmitted(resumed, AttemptAdmissionUnavailable)))
	deferred := readRun(t, s, run.ID)
	if deferred.Status != RunQueued || deferred.Failures != 0 || !deferred.Deadline.Equal(run.Deadline) {
		t.Fatalf("an exact no-start proof altered the Run's deadline or failure budget: %+v", deferred)
	}
	now = deferred.ReadyAt
	retry := claimRun(t, s, run.ID)
	if retry.WorkloadID != "worker-a" || retry.Attempt.Number != 3 {
		t.Fatalf("deferred attempt was redirected: %+v", retry)
	}
	check(t, s.finishProgram(ctx, retry, Outcome{ExitCode: 1}, nil))
	failed := readRun(t, s, run.ID)
	now = failed.ReadyAt
	retry = claimRun(t, s, run.ID)
	if retry.WorkloadID != "worker-a" || retry.Attempt.Number != 4 || retry.Run.Failures != 1 {
		t.Fatalf("program failure redirected the retry or lost its failure count: %+v", retry)
	}
}

func TestInstalledSQLiteRejectsOtherFormatsWithoutMutation(t *testing.T) {
	for _, format := range []string{"legacy", "opt-in"} {
		t.Run(format, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "existing.db")
			runner := stoppingRunner{stop: func(identity.Actor, string, string) (bool, error) { return false, nil }}
			var s *Service
			if format == "legacy" {
				var err error
				s, err = Open(ctx, Config{Path: path, Runner: runner})
				check(t, err)
			} else {
				store, err := OpenSQLiteWithWorkloadAssignments(ctx, path, WorkloadAssignmentCutover{})
				check(t, err)
				var assignments *WorkloadAssignmentService
				s, assignments = installedServices(t, store, Config{Runner: runner}, nil)
				setInstalledTestAssignment(t, assignments, "enroll-a", "worker-a", 0)
			}
			task := makeTask(t, s, "plain", spec())
			run := makeRun(t, s, task, "run", nil)
			claimRun(t, s, run.ID)
			canceled, err := s.CancelRun(ctx, testOwner, run.ID)
			check(t, err)
			if canceled.CommandStop != "pending" {
				t.Fatalf("fixture did not persist a pending stop: %+v", canceled)
			}
			check(t, s.Close())
			before, err := os.ReadFile(path)
			check(t, err)
			installed, err := OpenInstalledSQLite(ctx, path)
			if installed != nil {
				check(t, installed.Close())
			}
			wantError(t, err, schemainit.ErrIncompatible)
			after, err := os.ReadFile(path)
			check(t, err)
			if !bytes.Equal(before, after) {
				t.Fatal("refused open changed persistent state")
			}
		})
	}
}

func TestInstalledSQLiteResumesInitializationAndRejectsUnpinnedRun(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "installed.db")
	db, err := schemainit.OpenSQLite(ctx, path, installedSQLiteRole, installedSQLiteInitializing)
	check(t, err)
	check(t, db.Close())
	store, err := OpenInstalledSQLite(ctx, path)
	check(t, err)
	s, assignments := installedServices(t, store, Config{}, nil)
	setInstalledTestAssignment(t, assignments, "enroll-a", "worker-a", 0)
	task := makeTask(t, s, "plain", spec())
	run := makeRun(t, s, task, "run", nil)
	_, err = store.store.ExecContext(ctx, `DELETE FROM execution_run_workloads WHERE run_id = ?`, run.ID)
	check(t, err)
	check(t, store.Close())
	refused, err := OpenInstalledSQLite(ctx, path)
	if refused != nil {
		check(t, refused.Close())
	}
	wantError(t, err, schemainit.ErrIncompatible)
	legacy, err := OpenSQLiteStore(ctx, path)
	if legacy != nil {
		check(t, legacy.Close())
	}
	wantError(t, err, schemainit.ErrIncompatible)
}
