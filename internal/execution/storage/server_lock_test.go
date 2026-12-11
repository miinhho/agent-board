package storage

import (
	"context"
	"database/sql"
	"github.com/miinhho/agent-board/internal/execution"
	"sync/atomic"
	"testing"
	"time"
)

func lockServerRow(t *testing.T, s *sqlStore, tx *sql.Tx, table, id string) {
	t.Helper()
	var locked string
	check(t, tx.QueryRowContext(t.Context(), s.bind("SELECT id FROM "+table+" WHERE id = ? FOR UPDATE"), s.value(id)).Scan(&locked))
}

func serverDelayedSignal(t *testing.T, f *serverFixture, parked bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	holder, worker := f.stores[0].(*sqlStore), f.stores[1].(*sqlStore)
	task, err := holder.CreateTask(ctx, testOwner, "wait", signalSpec(), nil)
	check(t, err)
	run, err := holder.StartRun(ctx, testOwner, task.ID, "wait", nil, nil)
	check(t, err)
	attempt, err := holder.Claim(ctx, 1, false)
	check(t, err)
	check(t, holder.PrepareWait(ctx, testOwner, run.ID, attempt.Attempt.ID, "key"))
	expires := attempt.Attempt.Deadline
	wantStatus := execution.RunRunning
	if parked {
		_, err := holder.ParkAttempt(ctx, testOwner, run.ID, attempt.Attempt.ID, "key")
		check(t, err)
		expires = run.Deadline
		wantStatus = execution.RunWaiting
	}
	var clock atomic.Int64
	clock.Store(micros(expires.Add(-time.Microsecond)))
	worker.now = func() time.Time { return instant(clock.Load()) }
	tx, err := holder.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = tx.Rollback() }()
	lockServerRow(t, holder, tx, "execution_runs", run.ID)
	var blocker int
	pidQuery, waitQuery := "SELECT pg_backend_pid()", `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND ? = ANY(pg_blocking_pids(pid)))`
	if f.driver == "mysql" {
		pidQuery = "SELECT CONNECTION_ID()"
		waitQuery = `SELECT EXISTS(SELECT 1 FROM performance_schema.data_lock_waits w JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID WHERE t.PROCESSLIST_ID=?)`
	}
	check(t, tx.QueryRowContext(ctx, pidQuery).Scan(&blocker))
	signal := execution.Signal{RunID: run.ID, WaitKey: "key", Payload: []byte("too late")}
	done := make(chan error, 1)
	go func() { _, err := worker.CommitSignal(ctx, task, "wake", signal, nil); done <- err }()
	// Advance time only when the server observes this transaction blocking the
	// signal. Starting a goroutine alone does not establish that interleaving.
	for {
		var blocked bool
		check(t, holder.QueryRowContext(ctx, waitQuery, blocker).Scan(&blocked))
		if blocked {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("wake finished before lock release: %v", err)
		case <-ctx.Done():
			t.Fatal("wake never blocked on run lock")
		case <-time.After(time.Millisecond):
		}
	}
	clock.Store(micros(expires))
	check(t, tx.Rollback())
	wantError(t, <-done, execution.ErrInvalidSignal)
	// An expired wake cannot grant authority to its redelivery via a receipt.
	_, err = worker.CommitSignal(ctx, task, "wake", signal, nil)
	wantError(t, err, execution.ErrInvalidSignal)
	after, err := holder.GetRun(ctx, testOwner, run.ID)
	check(t, err)
	if after.Status != wantStatus || len(after.Signal) != 0 {
		t.Fatalf("late wake changed Run: %+v", after)
	}
}

func checkLockedWake(t *testing.T, f *serverFixture) {
	t.Helper()
	next, _, err := f.stores[1].NextWake(t.Context(), 1, true, execution.WakeBackoff{})
	check(t, err)
	if !next.After(f.clock) || next.Sub(f.clock) > 100*time.Millisecond {
		t.Fatalf("all overdue work locked at %s: wake %s must be bounded and in the future", f.clock, next)
	}
}

func serverLockedMaintenance(t *testing.T, f *serverFixture) {
	ctx := t.Context()
	holder, worker := f.stores[0].(*sqlStore), f.stores[1]
	req := spec()
	req.Schedule = execution.Schedule{Kind: execution.ScheduleRecurring, At: f.clock.Add(time.Second), Every: time.Second}
	task, err := holder.CreateTask(ctx, testOwner, "timer", req, nil)
	check(t, err)
	run, err := holder.StartRun(ctx, testOwner, task.ID, "lease", nil, nil)
	check(t, err)
	a, err := holder.Claim(ctx, 1, false)
	check(t, err)
	tx, err := holder.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = tx.Rollback() }()
	lockServerRow(t, holder, tx, "execution_tasks", task.ID)
	lockServerRow(t, holder, tx, "execution_runs", run.ID)
	for _, now := range []time.Time{a.Attempt.Deadline, run.Deadline} {
		f.clock = now
		check(t, worker.ScheduleOccurrences(ctx, nil))
		check(t, worker.Reconcile(ctx))
		checkLockedWake(t, f)
	}
	check(t, tx.Rollback())
	check(t, worker.ScheduleOccurrences(ctx, nil))
	check(t, worker.Reconcile(ctx))
	expired, err := worker.GetRun(ctx, testOwner, run.ID)
	check(t, err)
	if expired.Status != execution.RunDeadlineExceeded {
		t.Fatalf("unlocked run not expired: %+v", expired)
	}
	due, err := worker.Claim(ctx, 1, false)
	check(t, err)
	if due.Run.TaskID != task.ID || !due.Run.ReadyAt.Equal(f.clock) {
		t.Fatalf("unlocked occurrence not claimed: %+v", due)
	}
}

type observedClaims struct {
	execution.Store
	misses chan time.Time
}

func (s observedClaims) Claim(ctx context.Context, capacity int, tracked bool) (execution.ClaimedAttempt, error) {
	a, err := s.Store.Claim(ctx, capacity, tracked)
	if err == nil && a.Attempt.ID == "" {
		select {
		case s.misses <- time.Now():
		default:
		}
	}
	return a, err
}

func serverIdleLockedWorker(t *testing.T, f *serverFixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	holder := f.stores[0].(*sqlStore)
	holder.now, f.stores[1].(*sqlStore).now = time.Now, time.Now
	task, err := holder.CreateTask(ctx, testOwner, "wait-for-unlock", spec(), nil)
	check(t, err)
	run, err := holder.StartRun(ctx, testOwner, task.ID, "one", nil, nil)
	check(t, err)
	tx, err := holder.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = tx.Rollback() }()
	lockServerRow(t, holder, tx, "execution_runs", run.ID)
	store := observedClaims{Store: f.stores[1], misses: make(chan time.Time, 3)}
	starts := make(chan execution.Run, 1)
	service, err := execution.NewService(store, execution.Config{PollInterval: time.Hour, Runner: programFunc(func(_ context.Context, in execution.AttemptInput) (execution.Outcome, error) {
		starts <- in.Run
		return execution.Outcome{}, nil
	})})
	check(t, err)
	check(t, service.Start(ctx))
	defer func() { check(t, service.Stop(t.Context())) }()
	var first time.Time
	for i := range 3 {
		select {
		case stamp := <-store.misses:
			if i == 0 {
				first = stamp
			}
			if i == 2 && stamp.Sub(first) < lockedWorkRetry {
				t.Fatalf("three idle maintenance passes in %v", stamp.Sub(first))
			}
		case <-ctx.Done():
			t.Fatal("worker did not retry locked work")
		}
	}
	check(t, tx.Rollback())
	// No local nudge, new dispatch, or periodic poll: the worker must resume
	// the original Run when its bounded contention timer expires.
	select {
	case got := <-starts:
		if got.ID != run.ID {
			t.Fatalf("started %s, want %s", got.ID, run.ID)
		}
	case <-ctx.Done():
		t.Fatal("worker remained idle after the Run lock was released")
	}
}
