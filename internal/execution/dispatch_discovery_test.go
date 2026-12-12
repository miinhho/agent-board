package execution

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
)

type dispatchProbeStore struct {
	Store
	reads       int
	fail        func(int) bool
	beforeClaim func(context.Context) error
}

func (s *dispatchProbeStore) DiscoverDispatch(ctx context.Context, capacity int, canClaim bool, backoff WakeBackoff) (DispatchWake, error) {
	s.reads++
	if s.fail != nil && s.fail(s.reads) {
		return DispatchWake{}, errors.New("transient dispatch discovery failure")
	}
	return s.Store.DiscoverDispatch(ctx, capacity, canClaim, backoff)
}

func (s *dispatchProbeStore) Claim(ctx context.Context, capacity int, tracked bool, after time.Time) (ClaimedAttempt, error) {
	if s.beforeClaim != nil {
		before := s.beforeClaim
		s.beforeClaim = nil
		if err := before(ctx); err != nil {
			return ClaimedAttempt{}, err
		}
	}
	return s.Store.Claim(ctx, capacity, tracked, after)
}

func TestGuardedSQLiteDispatchSleepsUntilCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "state", "installed.sqlite")
		guard, err := sqlitestate.Hold(path)
		check(t, err)
		t.Cleanup(func() { check(t, guard.Close()) })
		store, err := OpenInstalledSQLite(t.Context(), path)
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		started := make(chan AttemptInput, 1)
		s, assignments := installedServices(t, store, Config{
			ExclusiveDispatch: true,
			Runner: installedTestRunner{programFunc: func(_ context.Context, in AttemptInput) (Outcome, error) {
				started <- in
				return Outcome{}, nil
			}},
		}, nil)
		t.Cleanup(func() { check(t, s.Stop(context.Background())) })
		setInstalledTestAssignment(t, assignments, "assign", "worker", 0)
		probe := &dispatchProbeStore{Store: s.store}
		s.store = probe
		check(t, s.Start(t.Context()))
		synctest.Wait()
		reads := probe.reads
		time.Sleep(time.Second)
		synctest.Wait()
		if probe.reads != reads {
			t.Fatalf("parked worker issued %d periodic dispatch reads", probe.reads-reads)
		}

		immediate := spec()
		immediate.Schedule.Kind = ScheduleImmediate
		task := makeTask(t, s, "new-commit", immediate)
		synctest.Wait()
		select {
		case in := <-started:
			if in.Run.ID != task.InitialRunID {
				t.Fatalf("started Run %q, want %q", in.Run.ID, task.InitialRunID)
			}
		default:
			t.Fatal("guarded worker did not discover a committed Run")
		}
	})
}

func TestDispatchRetriesDiscoveryWithoutAnotherCue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "retry-discovery.sqlite")
		writer := testOpen(t, path)
		task := makeTask(t, writer, "task", spec())
		run := makeRun(t, writer, task, "before-start", nil)
		check(t, writer.Close())
		s := testOpen(t, path, func(cfg *Config) {
			cfg.ExclusiveDispatch, cfg.PollInterval = true, 0
		})
		s.store = &dispatchProbeStore{Store: s.store, fail: func(read int) bool { return read == 1 }}
		check(t, s.Start(t.Context()))
		synctest.Wait()
		if got := readRun(t, s, run.ID); got.Status != RunQueued {
			t.Fatalf("failed discovery should not drain the queue: %+v", got)
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if got := readRun(t, s, run.ID); got.Status != RunSucceeded || got.AttemptCount != 1 {
			t.Fatalf("discovery did not recover without a commit: %+v", got)
		}
	})
}

func TestDispatchClaimRetryPreservesShortFutureWindow(t *testing.T) {
	for _, mode := range []string{"empty", "transient_error"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "claim-miss.sqlite")
				s := testOpen(t, path, func(cfg *Config) { cfg.PollInterval = 0 })
				peer := testOpen(t, path)
				task := makeTask(t, s, "manual", spec())
				first := makeRun(t, s, task, "won-by-peer", nil)
				short := spec()
				short.Schedule = Schedule{Kind: ScheduleOnce, At: time.Now().Add(10 * time.Millisecond)}
				short.RunTimeout = 5 * time.Millisecond
				later := makeTask(t, s, "short-window", short)
				if mode == "transient_error" {
					_, err := s.store.(*testSQLStore).db.ExecContext(t.Context(),
						`CREATE TRIGGER fail_first_run BEFORE UPDATE OF status ON execution_runs
						WHEN NEW.status = 'running' AND NEW.id = '`+first.ID+`'
						BEGIN SELECT RAISE(ABORT, 'claim fault'); END`)
					check(t, err)
				} else {
					s.store = &dispatchProbeStore{Store: s.store, beforeClaim: func(ctx context.Context) error {
						_, err := peer.CancelRun(ctx, testOwner, first.ID)
						return err
					}}
				}
				check(t, s.Start(t.Context()))
				synctest.Wait()
				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				if got := readRun(t, s, later.InitialRunID); got.Status != RunSucceeded || got.AttemptCount != 1 {
					t.Fatalf("failed claim suppressed an independent window: %+v", got)
				}
				if mode == "transient_error" {
					if got := readRun(t, s, first.ID); got.Status != RunQueued || got.AttemptCount != 0 {
						t.Fatalf("failed claim did not roll back: %+v", got)
					}
				}
			})
		})
	}
}

func TestDispatchKeepsDueClaimWhenMaintenanceRefreshFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testOpen(t, "", func(cfg *Config) { cfg.PollInterval = 0 })
		short := spec()
		short.Schedule = Schedule{Kind: ScheduleOnce, At: time.Now()}
		short.RunTimeout = 5 * time.Millisecond
		expired := makeTask(t, s, "expired", short)
		time.Sleep(short.RunTimeout)
		short.Schedule.At = time.Now()
		ready := makeTask(t, s, "ready", short)
		s.store = &dispatchProbeStore{Store: s.store, fail: func(read int) bool { return read == 2 }}
		check(t, s.Start(t.Context()))
		synctest.Wait()
		if got := readRun(t, s, expired.InitialRunID); got.Status != RunDeadlineExceeded {
			t.Fatalf("expired Run did not reconcile: %+v", got)
		}
		if got := readRun(t, s, ready.InitialRunID); got.Status != RunSucceeded || got.AttemptCount != 1 {
			t.Fatalf("failed refresh suppressed the known due claim: %+v", got)
		}
	})
}

func TestDispatchRevokesLocalCallDespiteDiscoveryFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		revoked := make(chan error, 1)
		s := testOpen(t, "", func(cfg *Config) {
			cfg.PollInterval = 0
			cfg.Runner = programFunc(func(ctx context.Context, _ AttemptInput) (Outcome, error) {
				<-ctx.Done()
				revoked <- ctx.Err()
				return Outcome{}, ctx.Err()
			})
		})
		task := makeTask(t, s, "manual", spec())
		run := makeRun(t, s, task, "active", nil)
		probe := &dispatchProbeStore{Store: s.store}
		s.store = probe
		check(t, s.Start(t.Context()))
		synctest.Wait()
		if got := readRun(t, s, run.ID); got.Status != RunRunning {
			t.Fatalf("expected a live call to revoke: %+v", got)
		}
		probe.fail = func(int) bool { return true }
		_, err := s.CancelRun(t.Context(), testOwner, run.ID)
		check(t, err)
		synctest.Wait()
		select {
		case err := <-revoked:
			wantError(t, err, context.Canceled)
		default:
			t.Fatal("failed discovery suppressed local lease revocation")
		}
	})
}

func TestDispatchResamplesKnownDeadlineAfterClockJumps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testOpen(t, "", func(cfg *Config) {
			cfg.ExclusiveDispatch, cfg.PollInterval = true, 0
		})
		var offset atomic.Int64
		s.setTestClock(func() time.Time { return time.Now().Add(time.Duration(offset.Load())) })
		sp := spec()
		sp.Schedule = Schedule{Kind: ScheduleOnce, At: time.Now().Add(time.Second)}
		task := makeTask(t, s, "once", sp)
		check(t, s.Start(t.Context()))
		synctest.Wait()

		offset.Store(int64(-time.Second))
		time.Sleep(time.Second)
		synctest.Wait()
		if got := readRun(t, s, task.InitialRunID); got.Status != RunQueued || got.AttemptCount != 0 {
			t.Fatalf("old process timer started a Run after the store clock moved backward: %+v", got)
		}

		offset.Store(0)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if got := readRun(t, s, task.InitialRunID); got.Status != RunSucceeded || got.AttemptCount != 1 {
			t.Fatalf("forward store clock jump did not make the Run eligible: %+v", got)
		}
	})
}
