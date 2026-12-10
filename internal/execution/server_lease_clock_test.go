package execution

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
)

func TestServerLeaseClock(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			dsn := dbtest.DSN(t, driver)
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			open := func() *sqlStore {
				store, err := OpenServerStore(ctx, driver, dsn)
				check(t, err)
				t.Cleanup(func() { check(t, store.Close()) })
				return store.(*sqlStore)
			}
			holder, worker := open(), open()
			// Exercise a non-UTC server session without changing the other pool.
			worker.db.SetMaxOpenConns(1)
			zone := `SET TIME ZONE 'Asia/Tokyo'`
			if driver == "mysql" {
				zone = `SET time_zone = '+09:00'`
			}
			_, err := worker.ExecContext(ctx, zone)
			check(t, err)
			slow := &Service{store: holder, config: Config{MaxConcurrent: 1}, now: func() time.Time { return time.Now().Add(-24 * time.Hour) }}
			fast := &Service{store: worker, config: Config{MaxConcurrent: 1}, now: func() time.Time { return time.Now().Add(24 * time.Hour) }}

			req := spec()
			req.AttemptTimeout = 1500 * time.Millisecond
			task, err := holder.CreateTask(ctx, testOwner, "clock", req, nil)
			check(t, err)
			run, err := holder.StartRun(ctx, testOwner, task.ID, "clock", nil, nil)
			check(t, err)
			first, err := slow.claim(ctx)
			check(t, err)
			if first.Run.ID != run.ID || !first.Attempt.Deadline.Equal(first.Attempt.StartedAt.Add(req.AttemptTimeout)) {
				t.Fatalf("first claim: %+v", first)
			}
			check(t, fast.store.Reconcile(ctx))
			check(t, fast.store.CheckpointAttempt(ctx, testOwner, run.ID, first.Attempt.ID, []byte("live checkpoint")))
			for _, service := range []*Service{slow, fast} {
				_, delay, err := service.nextWake(ctx, true, WakeBackoff{})
				check(t, err)
				if delay <= 0 || delay > req.AttemptTimeout {
					t.Fatalf("lease wake delay with application clock %s: %s", service.now(), delay)
				}
			}

			lock, err := holder.db.BeginTx(ctx, nil)
			check(t, err)
			defer func() { _ = lock.Rollback() }()
			lockServerRow(t, holder, lock, "execution_runs", run.ID)
			blocked := make(chan error, 1)
			go func() {
				blocked <- fast.store.CheckpointAttempt(ctx, testOwner, run.ID, first.Attempt.ID, []byte("late checkpoint"))
			}()
			waitForLeaseClockBlock(t, ctx, holder, lock)
			at, err := holder.currentTime(ctx, holder.queries)
			check(t, err)
			if !at.Before(first.Attempt.Deadline) {
				t.Fatal("checkpoint did not reach the Run lock before lease expiry")
			}
			for at.Before(first.Attempt.Deadline) {
				select {
				case err := <-blocked:
					t.Fatalf("checkpoint returned before release: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
				at, err = holder.currentTime(ctx, holder.queries)
				check(t, err)
			}
			// Reconciliation must skip a still-locked, genuinely expired row.
			skipCtx, stop := context.WithTimeout(ctx, time.Second)
			check(t, holder.Reconcile(skipCtx))
			stop()
			check(t, lock.Rollback())
			wantError(t, <-blocked, ErrStaleAttempt)
			check(t, slow.store.Reconcile(ctx))
			attempts, err := worker.ListAttempts(ctx, testOwner, run.ID)
			check(t, err)
			if len(attempts) != 1 || attempts[0].Status != AttemptExpired || attempts[0].FinishedAt.Before(first.Attempt.Deadline) {
				t.Fatalf("reconciled attempts: %+v", attempts)
			}

			capacity, err := holder.db.BeginTx(ctx, nil)
			check(t, err)
			defer func() { _ = capacity.Rollback() }()
			var slot int
			check(t, capacity.QueryRowContext(ctx, `SELECT id FROM execution_capacity WHERE id=1 FOR UPDATE`).Scan(&slot))
			type result struct {
				claim ClaimedAttempt
				err   error
			}
			claimed := make(chan result, 1)
			go func() {
				a, err := fast.claim(ctx)
				claimed <- result{a, err}
			}()
			waitForLeaseClockBlock(t, ctx, holder, capacity)
			releasedAfter, err := holder.currentTime(ctx, holder.queries)
			check(t, err)
			check(t, capacity.Rollback())
			second := <-claimed
			check(t, second.err)
			a := second.claim
			if a.Run.ID != run.ID || a.Attempt.Number != 2 || a.Attempt.StartedAt.Before(releasedAfter) ||
				!a.Attempt.Deadline.Equal(a.Attempt.StartedAt.Add(req.AttemptTimeout)) || string(a.Run.Checkpoint) != "live checkpoint" {
				t.Fatalf("recovered claim after capacity release at %s: %+v", releasedAfter, a)
			}
			_, err = slow.store.CompleteAttempt(ctx, a.AttemptInput, Outcome{}, nil)
			check(t, err)
		})
	}
}

func TestServerLeaseClockRechecksLockedRows(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			dsn := dbtest.DSN(t, driver)
			store, err := OpenServerStore(ctx, driver, dsn)
			check(t, err)
			t.Cleanup(func() { check(t, store.Close()) })
			observer, err := OpenServerStore(ctx, driver, dsn)
			check(t, err)
			t.Cleanup(func() { check(t, observer.Close()) })
			worker, peer := store.(*sqlStore), observer.(*sqlStore)

			worker.now = func() time.Time { return time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC) }
			task, err := worker.CreateTask(ctx, testOwner, "step", spec(), nil)
			check(t, err)
			run, err := worker.StartRun(ctx, testOwner, task.ID, "running", nil, nil)
			check(t, err)
			// Force a clock step between the two samples. The independent pool
			// verifies the real Run row is unlocked at selection time and locked
			// when the transaction takes its final clock reading.
			step := func(selection, locked time.Time, ids ...string) {
				sample := 0
				worker.now = func() time.Time {
					sample++
					for _, id := range ids {
						var found string
						err := peer.QueryRowContext(ctx, `SELECT id FROM execution_runs WHERE id = ? FOR UPDATE SKIP LOCKED`, peer.value(id)).Scan(&found)
						switch sample {
						case 1:
							check(t, err)
						case 2:
							wantError(t, err, sql.ErrNoRows)
						default:
							t.Fatalf("unexpected clock sample %d", sample)
						}
					}
					if sample == 1 {
						return selection
					}
					return locked
				}
				t.Cleanup(func() {
					if sample != 2 {
						t.Errorf("operation took %d clock samples, want 2", sample)
					}
				})
			}
			for _, at := range []time.Time{run.ReadyAt.Add(-time.Microsecond), run.Deadline} {
				step(run.ReadyAt, at, run.ID)
				claim, err := worker.Claim(ctx, 1, false)
				check(t, err)
				if claim.Attempt.ID != "" {
					t.Fatalf("claimed a Run outside its window at %s: %+v", at, claim)
				}
			}
			worker.now = func() time.Time { return run.ReadyAt }
			claim, err := worker.Claim(ctx, 1, false)
			check(t, err)
			if claim.Run.ID != run.ID || claim.Attempt.Number != 1 {
				t.Fatalf("invalid first claim: %+v", claim)
			}
			queued, err := worker.StartRun(ctx, testOwner, task.ID, "queued", nil, nil)
			check(t, err)
			reconciledAt := claim.Attempt.Deadline.Add(-time.Microsecond)
			step(queued.Deadline, reconciledAt, run.ID, queued.ID)
			check(t, worker.Reconcile(ctx))
			// The lock probe is for Reconcile, not the subsequent eligibility read.
			worker.now = func() time.Time { return reconciledAt }
			attempts, err := worker.ListAttempts(ctx, testOwner, run.ID)
			check(t, err)
			if len(attempts) != 1 || attempts[0].ID != claim.Attempt.ID || attempts[0].Status != AttemptRunning {
				t.Fatalf("attempt expired after clock stepped back: %+v", attempts)
			}
			after, err := worker.GetRun(ctx, testOwner, queued.ID)
			check(t, err)
			if after.Status != RunQueued {
				t.Fatalf("Run expired after clock stepped back: %+v", after)
			}
		})
	}
}

func waitForLeaseClockBlock(t *testing.T, ctx context.Context, holder *sqlStore, lock *sql.Tx) {
	t.Helper()
	pidQuery := `SELECT pg_backend_pid()`
	waitQuery := `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND ? = ANY(pg_blocking_pids(pid)))`
	if holder.driver == "mysql" {
		pidQuery = `SELECT CONNECTION_ID()`
		waitQuery = `SELECT EXISTS(SELECT 1 FROM performance_schema.data_lock_waits w JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID WHERE t.PROCESSLIST_ID=?)`
	}
	var blocker int
	check(t, lock.QueryRowContext(ctx, pidQuery).Scan(&blocker))
	for {
		var blocked bool
		check(t, holder.QueryRowContext(ctx, waitQuery, blocker).Scan(&blocked))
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
