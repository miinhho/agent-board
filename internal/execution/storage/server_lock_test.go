package storage

import (
	"context"
	"database/sql"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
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
	attempt, err := holder.Claim(ctx, 1, false, time.Time{})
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
	wake, err := f.stores[1].DiscoverDispatch(t.Context(), 1, true, execution.WakeBackoff{})
	check(t, err)
	retry := f.clock.Add(lockedWorkRetry)
	if !wake.LockedUntil.Equal(retry) || !wake.Next().Equal(retry) {
		t.Fatalf("all overdue work locked at %s: discovery = %+v; want retry %s", f.clock, wake, retry)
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
	a, err := holder.Claim(ctx, 1, false, time.Time{})
	check(t, err)
	tx, err := holder.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = tx.Rollback() }()
	lockServerRow(t, holder, tx, "execution_tasks", task.ID)
	lockServerRow(t, holder, tx, "execution_runs", run.ID)
	for _, now := range []time.Time{a.Attempt.Deadline, run.Deadline} {
		f.clock = now
		check(t, worker.ScheduleOccurrences(ctx, nil, time.Time{}))
		check(t, worker.Reconcile(ctx, time.Time{}))
		checkLockedWake(t, f)
	}
	check(t, tx.Rollback())
	check(t, worker.ScheduleOccurrences(ctx, nil, time.Time{}))
	check(t, worker.Reconcile(ctx, time.Time{}))
	expired, err := worker.GetRun(ctx, testOwner, run.ID)
	check(t, err)
	if expired.Status != execution.RunDeadlineExceeded {
		t.Fatalf("unlocked run not expired: %+v", expired)
	}
	due, err := worker.Claim(ctx, 1, false, time.Time{})
	check(t, err)
	if due.Run.TaskID != task.ID || !due.Run.ReadyAt.Equal(f.clock) {
		t.Fatalf("unlocked occurrence not claimed: %+v", due)
	}
}

type observedDispatch struct {
	execution.Store
	discoveries chan execution.DispatchWake
	claims      atomic.Int32
}

func (s *observedDispatch) DiscoverDispatch(ctx context.Context, capacity int, canClaim bool, backoff execution.WakeBackoff) (execution.DispatchWake, error) {
	wake, err := s.Store.DiscoverDispatch(ctx, capacity, canClaim, backoff)
	if err == nil {
		select {
		case s.discoveries <- wake:
		default:
		}
	}
	return wake, err
}

func (s *observedDispatch) Claim(ctx context.Context, capacity int, tracked bool, after time.Time) (execution.ClaimedAttempt, error) {
	s.claims.Add(1)
	return s.Store.Claim(ctx, capacity, tracked, after)
}

func waitForDispatch(t *testing.T, ctx context.Context, store *observedDispatch) execution.DispatchWake {
	t.Helper()
	select {
	case wake := <-store.discoveries:
		return wake
	case <-ctx.Done():
		t.Fatal("worker did not discover dispatch")
		return execution.DispatchWake{}
	}
}

func serverIdleCapacityLock(t *testing.T, f *serverFixture) {
	for _, future := range []bool{false, true} {
		name := "empty"
		if future {
			name = "future"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			holder := f.stores[0].(*sqlStore)
			want := execution.DispatchWake{Sampled: f.clock}
			if future {
				req := spec()
				req.Schedule = execution.Schedule{Kind: execution.ScheduleOnce, At: f.clock.Add(time.Second)}
				task, err := holder.CreateTask(ctx, testOwner, "future-window", req, nil)
				check(t, err)
				run, err := holder.GetRun(ctx, testOwner, task.InitialRunID)
				check(t, err)
				want.Claim, want.Reconcile = run.ReadyAt, run.Deadline
			}

			tx, err := holder.db.BeginTx(ctx, nil)
			check(t, err)
			defer func() { _ = tx.Rollback() }()
			var capacityRow int
			check(t, tx.QueryRowContext(ctx, `SELECT id FROM execution_capacity WHERE id=1 FOR UPDATE`).Scan(&capacityRow))
			store := &observedDispatch{Store: f.stores[1], discoveries: make(chan execution.DispatchWake, 3)}
			service, err := execution.NewService(store, execution.Config{Runner: installedTestRunner{}})
			check(t, err)
			check(t, service.Start(ctx))
			defer func() { check(t, service.Stop(ctx)) }()
			for range 3 {
				if got := waitForDispatch(t, ctx, store); got != want {
					t.Fatalf("discovery with capacity locked = %+v; want %+v", got, want)
				}
			}
			if claims := store.claims.Load(); claims != 0 {
				t.Fatalf("idle worker attempted %d claims while capacity was locked", claims)
			}
		})
	}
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
	store := &observedDispatch{Store: f.stores[1], discoveries: make(chan execution.DispatchWake, 3)}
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
		wake := waitForDispatch(t, ctx, store)
		if !wake.Claim.IsZero() || wake.LockedUntil.Sub(wake.Sampled) < lockedWorkRetry {
			t.Fatalf("locked Run advertised as claimable or missing retry: %+v", wake)
		}
		if i == 0 {
			first = wake.Sampled
		}
		if i == 2 && wake.Sampled.Sub(first) < lockedWorkRetry {
			t.Fatalf("three locked discoveries in %v", wake.Sampled.Sub(first))
		}
	}
	if claims := store.claims.Load(); claims != 0 {
		t.Fatalf("worker attempted %d claims for the locked Run", claims)
	}
	check(t, tx.Rollback())
	// Releasing the lock makes the original Run claimable without a new commit or cue.
	select {
	case got := <-starts:
		if got.ID != run.ID {
			t.Fatalf("started %s, want %s", got.ID, run.ID)
		}
	case <-ctx.Done():
		t.Fatal("worker remained idle after the Run lock was released")
	}
}
