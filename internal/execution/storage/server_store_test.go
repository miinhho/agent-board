package storage

import (
	"bytes"
	"context"
	"github.com/miinhho/agent-board/internal/execution"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
)

// Each participant has its own connection pool, as independently deployed workers do.
func compete[T any](t *testing.T, fn func(int) (T, error)) [2]T {
	t.Helper()
	var values [2]T
	var errs [2]error
	var group sync.WaitGroup
	start := make(chan struct{})
	for i := range 2 {
		group.Go(func() { <-start; values[i], errs[i] = fn(i) })
	}
	close(start)
	group.Wait()
	for _, err := range errs {
		check(t, err)
	}
	return values
}

type serverFixture struct {
	stores      [2]execution.Store
	clock       time.Time
	driver, dsn string
}

func (f *serverFixture) open(t *testing.T) {
	t.Helper()
	f.stores = compete(t, func(int) (execution.Store, error) { return OpenServerStore(t.Context(), f.driver, f.dsn) })
	for _, s := range f.stores {
		s.(*sqlStore).now = func() time.Time { return f.clock }
	}
}

func (f *serverFixture) close(t *testing.T) {
	t.Helper()
	for _, s := range f.stores {
		check(t, s.Close())
	}
}

func (f *serverFixture) reopen(t *testing.T) { t.Helper(); f.close(t); f.open(t) }

func TestServerStore(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		for _, tc := range []struct {
			name string
			run  func(*testing.T, *serverFixture)
		}{
			{"reservations_and_receipts", serverReplay}, {"lease_recovery", serverLeaseRecovery},
			{"buffered_wake_and_deadline_stop", serverBufferedWakeAndDeadlineStop},
			{"cron", serverCron}, {"wait_order", serverWaitOrder}, {"busy_run", serverBusyRun},
			{"locked_signal_lease", func(t *testing.T, f *serverFixture) { serverDelayedSignal(t, f, false) }},
			{"locked_signal_deadline", func(t *testing.T, f *serverFixture) { serverDelayedSignal(t, f, true) }},
			{"locked_maintenance", serverLockedMaintenance}, {"idle_locked_worker", serverIdleLockedWorker},
			{"dispatch_reasons", func(t *testing.T, f *serverFixture) { testDispatchReasons(t, f.stores[1], &f.clock) }},
			{"idle_capacity_lock", serverIdleCapacityLock},
		} {
			t.Run(driver+"/"+tc.name, func(t *testing.T) {
				f := &serverFixture{driver: driver, dsn: dbtest.DSN(t, driver), clock: time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC)}
				f.open(t)
				t.Cleanup(func() { f.close(t) })
				tc.run(t, f)
			})
		}
	}
}

const parent = "00-11111111111111111111111111111111-1111111111111111-01\napp=example"
const binaryPayload = "\x00\xff\\\x00\x80"

func serverOrigin(string, string) string { return parent }

func serverReplay(t *testing.T, f *serverFixture) {
	ctx, stores := t.Context(), &f.stores
	owner := testOwner
	prefix := strings.Repeat("opaque", 1000)
	owner.Namespace = prefix + "namespace\x00"
	requestKey := prefix + "\xff\x00 key "
	owner.SubjectID = "operator\x00é\\x00 "
	request := signalSpec()
	request.SignalSubscriptionID = prefix + "\x00sub "
	request.Schedule.Kind = execution.ScheduleEvent
	tasks := compete(t, func(i int) (execution.Task, error) { return stores[i].CreateTask(ctx, owner, requestKey, request, nil) })
	task := tasks[0]
	if task.ID == "" || task.ID != tasks[1].ID {
		t.Fatalf("duplicate task reservation: %v", tasks)
	}
	other := owner
	other.SubjectID = "operator\x00é\\x00"
	_, err := stores[1].GetTask(ctx, other, task.ID)
	wantError(t, err, execution.ErrNotFound)
	forged := task
	forged.Owner = other
	_, err = stores[1].CommitSignal(ctx, forged, "foreign", execution.Signal{}, nil)
	wantError(t, err, execution.ErrNotFound)
	bindings, err := stores[0].InboxBindings(ctx)
	check(t, err)
	if !slices.Equal(bindings, []execution.InboxBinding{{TaskID: task.ID, Owner: owner, Subscription: request.SignalSubscriptionID}}) {
		t.Fatalf("incorrect bindings: %+v", bindings)
	}
	_, err = stores[0].CreateTask(ctx, owner, "other", request, nil)
	wantError(t, err, execution.ErrConflict)
	changed := request
	changed.WorkspaceID = "different"
	_, err = stores[0].CreateTask(ctx, owner, requestKey, changed, nil)
	wantError(t, err, execution.ErrConflict)
	// A byte difference beyond the engine's index prefix, or a trailing space,
	// identifies a different reservation. Neither key is a collation key.
	neighbor := request
	neighbor.SignalSubscriptionID = strings.TrimSuffix(neighbor.SignalSubscriptionID, " ")
	distinct, err := stores[0].CreateTask(ctx, owner, strings.TrimSuffix(requestKey, " "), neighbor, nil)
	check(t, err)
	if distinct.ID == task.ID {
		t.Fatal("distinct reservation replayed the first task")
	}
	raw := []byte(binaryPayload)
	origin := serverOrigin
	taskReplay, err := stores[1].ReplayTask(ctx, owner, requestKey, request)
	check(t, err)
	if taskReplay.ID != task.ID {
		t.Fatalf("task replay: %+v", taskReplay)
	}
	_, err = stores[1].ReplayTask(ctx, owner, "missing", request)
	wantError(t, err, execution.ErrNotFound)
	eventSignal := execution.Signal{Payload: raw}
	// Reject the receipt after the event run insert. Redelivery must not see a
	// phantom receipt or a dispatch left behind by the aborted transaction.
	db := stores[0].(*sqlStore).db
	_, err = db.ExecContext(ctx, `ALTER TABLE execution_receipts ADD CONSTRAINT test_receipt_fault CHECK (octet_length(payload_hash) <> 32)`)
	check(t, err)
	if _, err := stores[1].CommitSignal(ctx, task, requestKey, eventSignal, origin); err == nil {
		t.Fatal("faulted receipt committed")
	}
	rolledBack, err := stores[0].ListRuns(ctx, owner, task.ID)
	check(t, err)
	if len(rolledBack) != 0 {
		t.Fatalf("run escaped receipt rollback: %+v", rolledBack)
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE execution_receipts DROP CONSTRAINT test_receipt_fault`)
	check(t, err)
	events := compete(t, func(i int) (execution.SignalCommit, error) {
		return stores[i].CommitSignal(ctx, task, requestKey, eventSignal, origin)
	})
	if events[0].RunID == "" || events[0].RunID != events[1].RunID || (events[0].Outcome == "event") == (events[1].Outcome == "event") {
		t.Fatalf("event delivery not committed exactly once: %+v", events)
	}
	eventID := events[0].RunID
	// Close all pools before redelivering: the receiver may have committed and died before ACK.
	f.reopen(t)
	replay, err := stores[1].CommitSignal(ctx, task, requestKey, eventSignal, func(string, string) string { t.Fatal("origin on replay"); return "" })
	check(t, err)
	if replay != (execution.SignalCommit{RunID: eventID}) {
		t.Fatalf("event replay: %+v", replay)
	}
	_, err = stores[1].CommitSignal(ctx, task, requestKey, execution.Signal{}, nil)
	wantError(t, err, execution.ErrInvalidSignal)
	got, err := stores[1].GetRunPayload(ctx, owner, eventID, execution.InputPayload)
	check(t, err)
	if !bytes.Equal(got, raw) {
		t.Fatalf("input: %x", got)
	}
	_, err = stores[1].GetRunPayload(ctx, other, eventID, execution.InputPayload)
	wantError(t, err, execution.ErrNotFound)
	f.clock = f.clock.Add(time.Microsecond)
	manual := compete(t, func(i int) (execution.Run, error) {
		return stores[i].StartRun(ctx, owner, task.ID, requestKey, raw, origin)
	})
	if manual[0].ID == "" || manual[0].ID != manual[1].ID {
		t.Fatalf("duplicate manual runs: %+v", manual)
	}
	_, err = stores[0].StartRun(ctx, owner, task.ID, requestKey, nil, nil)
	wantError(t, err, execution.ErrConflict)
	ids, cursor, err := stores[1].ListRunIDs(ctx, owner, task.ID, "", 1)
	check(t, err)
	if !slices.Equal(ids, []string{eventID}) || cursor != eventID {
		t.Fatalf("first history page: %v %s", ids, cursor)
	}
	ids, cursor, err = stores[0].ListRunIDs(ctx, owner, task.ID, cursor, 1)
	check(t, err)
	if !slices.Equal(ids, []string{manual[0].ID}) || cursor != "" {
		t.Fatalf("second history page: %v %s", ids, cursor)
	}
	_, _, err = stores[0].ListRunIDs(ctx, owner, task.ID, "invalid\x00\xff", 1)
	wantError(t, err, execution.ErrInvalid)
	for _, unknown := range []string{"bad\x00id", "bad\xffid", prefix, "\\x00"} {
		_, err := stores[0].GetTask(ctx, owner, unknown)
		wantError(t, err, execution.ErrNotFound)
		_, err = stores[0].GetRun(ctx, owner, unknown)
		wantError(t, err, execution.ErrNotFound)
		_, err = stores[0].ListAttempts(ctx, owner, unknown)
		wantError(t, err, execution.ErrNotFound)
		_, err = stores[0].StartRun(ctx, owner, unknown, "key", nil, nil)
		wantError(t, err, execution.ErrNotFound)
		stop, err := stores[0].ClaimCommandStop(ctx, eventID, unknown)
		check(t, err)
		if stop.RunID != "" {
			t.Fatalf("claimed a stop for invalid attempt %q: %+v", unknown, stop)
		}
	}
}

func serverLeaseRecovery(t *testing.T, f *serverFixture) {
	ctx, stores := t.Context(), &f.stores
	owner := testOwner
	other := owner
	other.Namespace = "another-namespace"
	raw := []byte(binaryPayload)
	request := signalSpec()
	request.Schedule.Kind = execution.ScheduleImmediate
	task, err := stores[0].CreateTask(ctx, owner, "immediate", request, serverOrigin)
	check(t, err)
	eventID := task.InitialRunID
	f.clock = f.clock.Add(time.Microsecond)
	backlog, err := stores[0].StartRun(ctx, owner, task.ID, "backlog", nil, nil)
	check(t, err)
	// Fail the run update *after* the attempt insert. Neither may become visible.
	db := stores[0].(*sqlStore).db
	_, err = db.ExecContext(ctx, `ALTER TABLE execution_runs ADD CONSTRAINT test_claim_fault CHECK (status <> 'running')`)
	check(t, err)
	_, err = stores[1].Claim(ctx, 1, true, time.Time{})
	if err == nil {
		t.Fatal("faulted claim committed")
	}
	attempts, err := stores[0].ListAttempts(ctx, owner, eventID)
	check(t, err)
	before, err := stores[0].GetRun(ctx, owner, eventID)
	check(t, err)
	if len(attempts) != 0 || before.Status != execution.RunQueued || before.AttemptCount != 0 {
		t.Fatalf("partial claim: %+v %+v", before, attempts)
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE execution_runs DROP CONSTRAINT test_claim_fault`)
	check(t, err)
	wake, err := stores[0].DiscoverDispatch(ctx, 1, true, execution.WakeBackoff{})
	check(t, err)
	if !wake.Claim.Equal(before.ReadyAt) {
		t.Fatalf("claim wake %s; want %s", wake.Claim, before.ReadyAt)
	}
	claims := compete(t, func(i int) (execution.ClaimedAttempt, error) { return stores[i].Claim(ctx, 1, true, time.Time{}) })
	a := claims[0]
	if a.Attempt.ID == "" {
		a = claims[1]
	}
	if (claims[0].Attempt.ID == "") == (claims[1].Attempt.ID == "") || a.Run.ID != eventID || a.TraceContext != parent {
		t.Fatalf("capacity or trace mismatch: %+v", claims)
	}
	active, err := stores[1].ActiveAttempts(ctx, []string{a.Attempt.ID})
	check(t, err)
	if _, ok := active[a.Attempt.ID]; len(active) != 1 || !ok {
		t.Fatalf("active leases: %+v", active)
	}
	// Keep only the event runnable; then recover its checkpoint and lease after restart.
	_, _, err = stores[1].CancelRun(ctx, owner, backlog.ID)
	check(t, err)
	check(t, stores[1].CheckpointAttempt(ctx, owner, eventID, a.Attempt.ID, raw))
	f.reopen(t)
	f.clock = a.Attempt.Deadline
	check(t, stores[0].Reconcile(ctx, time.Time{}))
	_, err = stores[1].CompleteAttempt(ctx, a.AttemptInput, execution.Outcome{}, nil)
	wantError(t, err, execution.ErrStaleAttempt)
	b, err := stores[0].Claim(ctx, 1, true, time.Time{})
	check(t, err)
	if b.Run.ID != eventID || b.Attempt.Number != 2 || b.Attempt.ID == a.Attempt.ID || !bytes.Equal(b.Run.Checkpoint, raw) || b.TraceContext != parent {
		t.Fatalf("recovered lease: %+v", b)
	}
	key := "k\x00\\x00"
	check(t, stores[1].PrepareWait(ctx, owner, eventID, b.Attempt.ID, key))
	signal := execution.Signal{RunID: eventID, WaitKey: key, Payload: raw}
	var parked execution.RunTrace
	var accepted execution.SignalCommit
	compete(t, func(i int) (int, error) {
		var err error
		if i == 0 {
			parked, err = stores[i].ParkAttempt(ctx, owner, eventID, b.Attempt.ID, key)
		} else {
			accepted, err = stores[i].CommitSignal(ctx, task, "wake", signal, nil)
		}
		return i, err
	})
	if parked.Parent != parent || accepted.TraceContext != parent || (accepted.Outcome != "wake_ready" && accepted.Outcome != "wake_buffered") {
		t.Fatalf("park/wake outcomes %+v %+v", parked, accepted)
	}
	f.reopen(t)
	replay, err := stores[1].CommitSignal(ctx, task, "wake", signal, nil)
	check(t, err)
	if replay != (execution.SignalCommit{RunID: eventID}) {
		t.Fatalf("wake receipt lost: %+v", replay)
	}
	c, err := stores[1].Claim(ctx, 1, true, time.Time{})
	check(t, err)
	if c.Attempt.Number != 3 || c.Run.WaitKey != key || !bytes.Equal(c.Run.Signal, raw) || c.TraceContext != parent {
		t.Fatalf("resumed attempt: %+v", c)
	}
	_, _, err = stores[0].CancelRun(ctx, other, eventID)
	wantError(t, err, execution.ErrNotFound)
	canceled, stop, err := stores[0].CancelRun(ctx, owner, eventID)
	check(t, err)
	if canceled.Status != execution.RunCanceled || canceled.CommandStop != "pending" || stop != c.Attempt.ID {
		t.Fatalf("cancellation: %+v %q", canceled, stop)
	}
	f.reopen(t)
	_, stop, err = stores[1].CancelRun(ctx, owner, eventID)
	check(t, err)
	if stop != c.Attempt.ID {
		t.Fatalf("lost stop target: %s", stop)
	}
	_, err = stores[0].CompleteAttempt(ctx, c.AttemptInput, execution.Outcome{}, nil)
	wantError(t, err, execution.ErrStaleAttempt)
	unknown, err := stores[0].ClaimCommandStop(ctx, eventID, b.Attempt.ID)
	check(t, err)
	if unknown.RunID != "" {
		t.Fatalf("claimed stop for old attempt: %+v", unknown)
	}
	command, err := stores[0].ClaimCommandStop(ctx, eventID, c.Attempt.ID)
	check(t, err)
	if command.AttemptID != c.Attempt.ID || command.Owner != owner || command.WorkspaceID != task.Spec.WorkspaceID {
		t.Fatalf("claimed wrong stop: %+v", command)
	}
	check(t, stores[1].SettleCommandStop(ctx, command, true))
	wantError(t, stores[0].SettleCommandStop(ctx, command, true), execution.ErrStaleCommandStop)
	canceled, stop, err = stores[1].CancelRun(ctx, owner, eventID)
	check(t, err)
	if canceled.CommandStop != "confirmed" || stop != "" {
		t.Fatalf("confirmed stop: %+v %q", canceled, stop)
	}
	attempts, err = stores[0].ListAttempts(ctx, owner, eventID)
	check(t, err)
	if len(attempts) != 3 || attempts[0].Status != execution.AttemptExpired || attempts[1].Status != execution.AttemptWaiting || attempts[2].Status != execution.AttemptCanceled {
		t.Fatalf("attempt history: %+v", attempts)
	}
}

func serverBufferedWakeAndDeadlineStop(t *testing.T, f *serverFixture) {
	ctx, stores := t.Context(), &f.stores
	owner := testOwner
	task, err := stores[0].CreateTask(ctx, owner, "task", signalSpec(), nil)
	check(t, err)
	run, err := stores[0].StartRun(ctx, owner, task.ID, "run", nil, nil)
	check(t, err)
	first, err := stores[0].Claim(ctx, 1, true, time.Time{})
	check(t, err)
	signal := execution.Signal{RunID: run.ID, WaitKey: "key", Payload: []byte(binaryPayload)}
	check(t, stores[0].PrepareWait(ctx, owner, run.ID, first.Attempt.ID, signal.WaitKey))
	accepted, err := stores[1].CommitSignal(ctx, task, "early", signal, nil)
	check(t, err)
	if accepted.Outcome != "wake_buffered" {
		t.Fatalf("early signal: %+v", accepted)
	}

	f.reopen(t)
	f.clock = first.Attempt.Deadline
	check(t, stores[0].Reconcile(ctx, time.Time{}))
	replacement, err := stores[1].Claim(ctx, 1, true, time.Time{})
	check(t, err)
	check(t, stores[1].PrepareWait(ctx, owner, run.ID, replacement.Attempt.ID, signal.WaitKey))
	_, err = stores[0].ParkAttempt(ctx, owner, run.ID, first.Attempt.ID, signal.WaitKey)
	wantError(t, err, execution.ErrStaleAttempt)
	_, err = stores[1].ParkAttempt(ctx, owner, run.ID, replacement.Attempt.ID, signal.WaitKey)
	check(t, err)
	resumed, err := stores[0].Claim(ctx, 1, true, time.Time{})
	check(t, err)
	if resumed.Run.ID != run.ID || resumed.Attempt.Number != 3 || !bytes.Equal(resumed.Run.Signal, signal.Payload) {
		t.Fatalf("resumed attempt: %+v", resumed)
	}
	wantError(t, stores[0].PrepareWait(ctx, owner, run.ID, resumed.Attempt.ID, signal.WaitKey), execution.ErrConflict)
	replay, err := stores[1].CommitSignal(ctx, task, "early", signal, nil)
	check(t, err)
	if replay != (execution.SignalCommit{RunID: run.ID}) {
		t.Fatalf("wake replay: %+v", replay)
	}

	f.clock = run.Deadline
	for i := range 2 {
		got, stop, err := stores[i].CancelRun(ctx, owner, run.ID)
		check(t, err)
		if got.Status != execution.RunDeadlineExceeded || got.CommandStop != "pending" || stop != resumed.Attempt.ID {
			t.Fatalf("deadline cancellation %d: %+v, stop %q", i, got, stop)
		}
		if i == 0 {
			f.reopen(t)
		}
	}

	untracked, err := stores[0].StartRun(ctx, owner, task.ID, "untracked", nil, nil)
	check(t, err)
	claimed, err := stores[0].Claim(ctx, 1, false, time.Time{})
	check(t, err)
	if claimed.Run.ID != untracked.ID || claimed.Attempt.ID == "" {
		t.Fatalf("untracked claim: %+v", claimed)
	}
	f.reopen(t)
	f.clock = untracked.Deadline
	for _, store := range stores {
		got, stop, err := store.CancelRun(ctx, owner, untracked.ID)
		check(t, err)
		if got.Status != execution.RunDeadlineExceeded || got.CommandStop != "" || stop != "" {
			t.Fatalf("untracked deadline cancellation: %+v, stop %q", got, stop)
		}
	}
}

func serverCron(t *testing.T, f *serverFixture) {
	ctx, stores, owner := t.Context(), &f.stores, testOwner
	raw := []byte(binaryPayload)
	origin := serverOrigin
	cron := spec()
	cron.Schedule = execution.Schedule{Kind: execution.ScheduleRecurring, Cron: "*/5 * * * *"}
	task, err := stores[0].CreateTask(ctx, owner, "cron", cron, nil)
	check(t, err)
	f.clock = time.Date(2030, 1, 7, 9, 15, 1, 0, time.UTC)
	compete(t, func(i int) (int, error) { return i, stores[i].ScheduleOccurrences(ctx, origin, time.Time{}) })
	f.reopen(t)
	check(t, stores[1].ScheduleOccurrences(ctx, origin, time.Time{}))
	runs, err := stores[0].ListRuns(ctx, owner, task.ID)
	check(t, err)
	if len(runs) != 1 || !runs[0].ReadyAt.Equal(f.clock.Truncate(time.Minute)) {
		t.Fatalf("duplicated or skipped cron occurrence: %+v", runs)
	}
	final, err := stores[1].Claim(ctx, 1, false, time.Time{})
	check(t, err)
	if final.Run.ID != runs[0].ID {
		t.Fatalf("cron not dispatched: %+v", final)
	}
	_, err = stores[0].CompleteAttempt(ctx, final.AttemptInput, execution.Outcome{Checkpoint: raw}, nil)
	check(t, err)
	done, err := stores[1].GetRun(ctx, owner, final.Run.ID)
	check(t, err)
	if done.Status != execution.RunSucceeded || !bytes.Equal(done.Checkpoint, raw) {
		t.Fatalf("cron completion: %+v", done)
	}
}

func serverWaitOrder(t *testing.T, f *serverFixture) {
	ctx, stores := t.Context(), &f.stores
	task, err := stores[0].CreateTask(ctx, testOwner, "wait", signalSpec(), nil)
	check(t, err)
	for _, early := range []bool{true, false} {
		name := "park-first"
		if early {
			name = "wake-first"
		}
		run, err := stores[0].StartRun(ctx, testOwner, task.ID, name, nil, serverOrigin)
		check(t, err)
		a, err := stores[1].Claim(ctx, 1, true, time.Time{})
		check(t, err)
		check(t, stores[1].PrepareWait(ctx, testOwner, run.ID, a.Attempt.ID, "key"))
		park := func() { _, err := stores[0].ParkAttempt(ctx, testOwner, run.ID, a.Attempt.ID, "key"); check(t, err) }
		if !early {
			park()
		}
		first := execution.Signal{RunID: run.ID, WaitKey: "key", Payload: []byte(binaryPayload)}
		accept, err := stores[1].CommitSignal(ctx, task, name, first, nil)
		check(t, err)
		want := "wake_ready"
		second := execution.Signal{RunID: run.ID, WaitKey: first.WaitKey, Payload: []byte("later")}
		secondID := name + "-second"
		if early {
			want = "wake_buffered"
			// A second eligible message is receipted, but cannot replace the first.
			buffered, err := stores[1].CommitSignal(ctx, task, secondID, second, nil)
			check(t, err)
			if buffered != (execution.SignalCommit{RunID: run.ID}) {
				t.Fatalf("second buffered signal: %+v", buffered)
			}
			f.reopen(t)
			park()
		}
		if accept.Outcome != want || accept.TraceContext != parent {
			t.Fatalf("%s: %+v", name, accept)
		}
		f.reopen(t)
		resumed, err := stores[0].Claim(ctx, 1, false, time.Time{})
		check(t, err)
		if resumed.Run.ID != run.ID || resumed.Attempt.Number != 2 || !bytes.Equal(resumed.Run.Signal, first.Payload) {
			t.Fatalf("%s resumed %+v", name, resumed)
		}
		_, err = stores[1].CompleteAttempt(ctx, resumed.AttemptInput, execution.Outcome{}, nil)
		check(t, err)
		if early {
			f.reopen(t)
			replayed, err := stores[1].CommitSignal(ctx, task, secondID, second, nil)
			check(t, err)
			if replayed != (execution.SignalCommit{RunID: run.ID}) {
				t.Fatalf("second buffered receipt did not replay to the original Run: %+v", replayed)
			}
			after, err := stores[0].GetRun(ctx, testOwner, run.ID)
			check(t, err)
			extra, err := stores[0].Claim(ctx, 1, false, time.Time{})
			check(t, err)
			attempts, err := stores[0].ListAttempts(ctx, testOwner, run.ID)
			check(t, err)
			if after.Status != execution.RunSucceeded || !bytes.Equal(after.Signal, first.Payload) || extra.Attempt.ID != "" ||
				len(attempts) != 2 || attempts[0].ID != a.Attempt.ID || attempts[1].ID != resumed.Attempt.ID {
				t.Fatalf("second receipt replay changed the wake or attempts: run=%+v attempts=%+v extra=%+v", after, attempts, extra)
			}
		}
	}
}

func serverBusyRun(t *testing.T, f *serverFixture) {
	ctx, stores := t.Context(), &f.stores
	now := f.clock
	req := spec()
	req.Schedule = execution.Schedule{Kind: execution.ScheduleOnce, At: now.Add(time.Minute)}
	task, err := stores[0].CreateTask(ctx, testOwner, "once", req, nil)
	check(t, err)
	early, err := stores[1].Claim(ctx, 1, false, time.Time{})
	check(t, err)
	if early.Attempt.ID != "" {
		t.Fatalf("claimed before due: %+v", early)
	}
	f.clock = req.Schedule.At.Add(time.Microsecond)
	// Hold the first ready run on a third connection. The worker must claim
	// different eligible work without waiting for this transaction to finish.
	s := stores[0].(*sqlStore)
	tx, err := s.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = tx.Rollback() }()
	var id string
	check(t, tx.QueryRowContext(ctx, s.bind(`SELECT id FROM execution_runs WHERE id=? FOR UPDATE`), s.value(task.InitialRunID)).Scan(&id))
	claimCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	empty, err := stores[1].Claim(claimCtx, 1, false, time.Time{})
	check(t, err)
	if empty.Attempt.ID != "" {
		t.Fatalf("locked run was claimable: %+v", empty)
	}
	checkLockedWake(t, f)
	// A different future timer must not be rounded up to the contention retry.
	req.Schedule.At = f.clock.Add(time.Millisecond)
	req.RunTimeout = time.Millisecond
	future, err := stores[0].CreateTask(ctx, testOwner, "next-timer", req, nil)
	check(t, err)
	wake, err := stores[1].DiscoverDispatch(ctx, 1, true, execution.WakeBackoff{})
	check(t, err)
	if !wake.Claim.Equal(req.Schedule.At) || !wake.LockedUntil.Equal(f.clock.Add(lockedWorkRetry)) {
		t.Fatalf("locked due Run hid future claim %v, or lost retry: %+v", req.Schedule.At, wake)
	}
	// Both rows are now locked. Releasing only the future one just before it
	// is due must leave enough time to claim it during its one-millisecond window.
	futureLock, err := s.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = futureLock.Rollback() }()
	lockServerRow(t, s, futureLock, "execution_runs", future.InitialRunID)
	wake, err = stores[1].DiscoverDispatch(ctx, 1, true, execution.WakeBackoff{})
	check(t, err)
	if !wake.Claim.Equal(req.Schedule.At) || !wake.Next().Equal(req.Schedule.At) {
		t.Fatalf("locked future claim %v did not take priority over retry: %+v", req.Schedule.At, wake)
	}
	f.clock = req.Schedule.At.Add(-time.Microsecond)
	check(t, futureLock.Rollback())
	f.clock = wake.Claim
	timed, err := stores[1].Claim(ctx, 1, false, time.Time{})
	check(t, err)
	if timed.Run.ID != future.InitialRunID {
		t.Fatalf("missed released run's execution window: %+v", timed)
	}
	_, err = stores[1].CompleteAttempt(ctx, timed.AttemptInput, execution.Outcome{}, nil)
	check(t, err)
	next, err := stores[0].StartRun(ctx, testOwner, task.ID, "later", nil, nil)
	check(t, err)
	wake, err = stores[1].DiscoverDispatch(ctx, 1, true, execution.WakeBackoff{})
	check(t, err)
	if !wake.Claim.Equal(next.ReadyAt) || !wake.LockedUntil.IsZero() {
		t.Fatalf("independent ready run delayed: %+v; ready at %v", wake, next.ReadyAt)
	}
	claim, err := stores[1].Claim(claimCtx, 1, false, time.Time{})
	check(t, err)
	if claim.Run.ID != next.ID {
		t.Fatalf("claimed locked run: %+v", claim)
	}
	check(t, tx.Rollback())
	_, err = stores[1].CompleteAttempt(ctx, claim.AttemptInput, execution.Outcome{}, nil)
	check(t, err)
	wake, err = stores[1].DiscoverDispatch(ctx, 1, true, execution.WakeBackoff{})
	check(t, err)
	if !wake.Claim.Equal(task.Spec.Schedule.At) {
		t.Fatalf("released run not visible: %+v", wake)
	}
	resumed, err := stores[1].Claim(ctx, 1, false, time.Time{})
	check(t, err)
	if resumed.Run.ID != task.InitialRunID {
		t.Fatalf("did not resume unlocked work: %+v", resumed)
	}
}

func TestSQLiteDispatchReasons(t *testing.T) {
	f := testOpen(t, "")
	testDispatchReasons(t, f.store, fixedClock(f))
}

func testDispatchReasons(t *testing.T, store execution.Store, clock *time.Time) {
	t.Helper()
	ctx := t.Context()
	base := *clock
	plain, err := store.CreateTask(ctx, testOwner, "manual", spec(), nil)
	check(t, err)
	run, err := store.StartRun(ctx, testOwner, plain.ID, "active", nil, nil)
	check(t, err)
	active, err := store.Claim(ctx, 2, false, time.Time{})
	check(t, err)
	if active.Run.ID != run.ID {
		t.Fatalf("leased Run %q; want %q", active.Run.ID, run.ID)
	}

	recurring := func(key string, at time.Time) execution.Task {
		t.Helper()
		req := spec()
		req.Schedule = execution.Schedule{Kind: execution.ScheduleRecurring, At: at, Every: time.Minute}
		task, err := store.CreateTask(ctx, testOwner, key, req, nil)
		check(t, err)
		return task
	}
	scheduleAt, futureSchedule := base.Add(time.Second), base.Add(20*time.Second)
	oldTask := recurring("recurring", scheduleAt)
	newTask := recurring("future-recurring", futureSchedule)
	*clock = base.Add(2 * time.Second)
	queued, err := store.StartRun(ctx, testOwner, plain.ID, "queued", nil, nil)
	check(t, err)
	req := spec()
	req.Schedule = execution.Schedule{Kind: execution.ScheduleOnce, At: base.Add(30 * time.Second)}
	future, err := store.CreateTask(ctx, testOwner, "future-claim", req, nil)
	check(t, err)

	for _, now := range []time.Time{*clock, active.Attempt.Deadline} {
		*clock = now
		for _, tc := range []struct {
			capacity int
			canClaim bool
			claim    time.Time
		}{
			{2, true, queued.ReadyAt},
			{1, true, time.Time{}},
			{2, false, time.Time{}},
		} {
			got, err := store.DiscoverDispatch(ctx, tc.capacity, tc.canClaim, execution.WakeBackoff{})
			check(t, err)
			want := execution.DispatchWake{
				Sampled: now, Schedule: scheduleAt, Reconcile: active.Attempt.Deadline, Claim: tc.claim,
			}
			if got != want {
				t.Fatalf("capacity=%d canClaim=%t: discovery = %+v; want %+v", tc.capacity, tc.canClaim, got, want)
			}
		}
	}
	failedAt := *clock
	backoff := execution.WakeBackoff{Schedule: failedAt, Reconcile: failedAt, Claim: failedAt}
	for _, now := range []time.Time{failedAt, req.Schedule.At} {
		*clock = now
		got, err := store.DiscoverDispatch(ctx, 2, true, backoff)
		check(t, err)
		want := execution.DispatchWake{Sampled: now, Schedule: futureSchedule, Claim: req.Schedule.At, Reconcile: run.Deadline}
		if got != want {
			t.Fatalf("backoff hid newer work: discovery = %+v; want %+v", got, want)
		}
	}
	claim, err := store.Claim(ctx, 2, false, failedAt)
	check(t, err)
	if claim.Run.ID != future.InitialRunID {
		t.Fatalf("claim during backoff selected %q; want %q", claim.Run.ID, future.InitialRunID)
	}
	check(t, store.ScheduleOccurrences(ctx, nil, failedAt))
	oldRuns, err := store.ListRuns(ctx, testOwner, oldTask.ID)
	check(t, err)
	newRuns, err := store.ListRuns(ctx, testOwner, newTask.ID)
	check(t, err)
	if len(oldRuns) != 0 || len(newRuns) != 1 || !newRuns[0].ReadyAt.Equal(futureSchedule) {
		t.Fatalf("schedule during backoff: older=%+v newer=%+v", oldRuns, newRuns)
	}

	check(t, store.Reconcile(ctx, failedAt))
	held, err := store.GetRun(ctx, testOwner, run.ID)
	check(t, err)
	if held.Status != execution.RunRunning || held.ActiveAttemptID != active.Attempt.ID {
		t.Fatalf("lease at cutoff was reconciled during backoff: %+v", held)
	}
	*clock = run.Deadline
	check(t, store.Reconcile(ctx, failedAt))
	expired, err := store.GetRun(ctx, testOwner, run.ID)
	check(t, err)
	if expired.Status != execution.RunDeadlineExceeded {
		t.Fatalf("newer Run deadline was not reconciled during backoff: %+v", expired)
	}
}
