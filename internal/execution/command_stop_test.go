package execution

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type stopWakeProbe struct {
	Store
	reads  atomic.Int64
	before func()
}

func (s *stopWakeProbe) NextCommandStop(ctx context.Context) (time.Time, time.Time, error) {
	s.reads.Add(1)
	if s.before != nil {
		s.before()
	}
	return s.Store.NextCommandStop(ctx)
}

type stopSpanProbe struct {
	*tracetest.SpanRecorder
	onStart func(sdktrace.ReadWriteSpan)
	onEnd   func(sdktrace.ReadOnlySpan)
}

func (p stopSpanProbe) OnStart(ctx context.Context, span sdktrace.ReadWriteSpan) {
	if p.onStart != nil {
		p.onStart(span)
	}
	p.SpanRecorder.OnStart(ctx, span)
}

func (p stopSpanProbe) OnEnd(span sdktrace.ReadOnlySpan) {
	if p.onEnd != nil {
		p.onEnd(span)
	}
}

func TestGuardedCommandStopWaitsForRetryDeadline(t *testing.T) {
	t.Run("stable_clock", func(t *testing.T) { testGuardedCommandStopRetry(t, false) })
	t.Run("clock_jump", func(t *testing.T) { testGuardedCommandStopRetry(t, true) })
}

func testGuardedCommandStopRetry(t *testing.T, jump bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		path := filepath.Join(t.TempDir(), "state", "installed.sqlite")
		guard, err := sqlitestate.Hold(path)
		check(t, err)
		t.Cleanup(func() { check(t, guard.Close()) })
		store, err := OpenInstalledSQLite(ctx, path)
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		var offset atomic.Int64
		store.store.setClock(func() time.Time { return time.Now().Add(time.Duration(offset.Load())) })
		type stopCall struct {
			claim CommandStopClaim
			at    time.Time
		}
		calls := make(chan stopCall, 2)
		var attempts atomic.Int32
		runner := installedTestRunner{stop: func(claim CommandStopClaim) (bool, error) {
			confirmed := attempts.Add(1) == 2
			calls <- stopCall{claim, time.Now()}
			return confirmed, nil
		}}
		observing, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		var exported atomic.Int64
		tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(stopSpanProbe{
			SpanRecorder: tracetest.NewSpanRecorder(),
			onEnd: func(span sdktrace.ReadOnlySpan) {
				if span.Name() == "execution.command.stop" && exported.Add(1) == 1 {
					close(observing)
					<-release
				}
			},
		}))
		s, assignments := installedServices(t, store, Config{
			Runner: runner, ExclusiveDispatch: true, Tracer: tracer.Tracer("test"),
		}, nil)
		t.Cleanup(func() { check(t, s.Stop(context.Background())) })
		setInstalledTestAssignment(t, assignments, "assign", "worker-a", 0)
		task := makeTask(t, s, "manual", spec())
		run := makeRun(t, s, task, "run", nil)
		in := claimRun(t, s, run.ID)
		probe := &stopWakeProbe{Store: s.store}
		s.store = probe
		check(t, s.Start(ctx))
		synctest.Wait()
		reads := probe.reads.Load()
		time.Sleep(950 * time.Millisecond)
		synctest.Wait()
		if probe.reads.Load() != reads {
			t.Fatal("idle guarded worker polled the stop queue")
		}

		canceled := make(chan error, 1)
		go func() {
			_, err := s.CancelRun(ctx, testOwner, run.ID)
			canceled <- err
		}()
		first := <-calls
		assertInstalledStopClaim(t, first.claim, in)
		<-observing
		synctest.Wait()
		if got := readRun(t, s, run.ID); got.Status != RunCanceled || got.CommandStop != "pending" {
			t.Fatalf("unconfirmed stop: %+v", got)
		}
		reads = probe.reads.Load()
		want := time.Second
		if jump {
			offset.Store(int64(time.Second))
			want = commandStopClockResample
		}
		time.Sleep(want - time.Millisecond)
		synctest.Wait()
		if len(calls) != 0 || probe.reads.Load()-reads > 1 {
			t.Fatal("guarded worker retried early or polled a known deadline")
		}
		time.Sleep(time.Millisecond)
		synctest.Wait()
		select {
		case got := <-calls:
			assertInstalledStopClaim(t, got.claim, in)
			if got.claim.Token == first.claim.Token || got.at.Sub(first.at) != want {
				t.Fatalf("retry used the old lease or wrong deadline: %v", got.at.Sub(first.at))
			}
		default:
			t.Fatal("persisted retry did not wake the worker")
		}
		if got := readRun(t, s, run.ID); got.Status != RunCanceled || got.CommandStop != "confirmed" {
			t.Fatalf("confirmation changed the Run outcome: %+v", got)
		}
		unblock()
		check(t, <-canceled)
	})
}

func TestGuardedCommandStopRecoversStalledForegroundLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		observing, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		var spans atomic.Int32
		tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(stopSpanProbe{
			SpanRecorder: tracetest.NewSpanRecorder(),
			onStart: func(span sdktrace.ReadWriteSpan) {
				if span.Name() == "execution.command.stop" && spans.Add(1) == 1 {
					close(observing)
					<-release
				}
			},
		}))
		calls := make(chan string, 2)
		s := testOpen(t, "", func(cfg *Config) {
			cfg.ExclusiveDispatch, cfg.Tracer = true, tracer.Tracer("test")
			cfg.Runner = stoppingRunner{stop: func(_ identity.Actor, _, attempt string) (bool, error) {
				calls <- attempt
				return true, nil
			}}
		})
		task := makeTask(t, s, "manual", spec())
		run := makeRun(t, s, task, "run", nil)
		in := claimRun(t, s, run.ID)
		check(t, s.Start(ctx))
		synctest.Wait()

		canceled := make(chan error, 1)
		go func() {
			_, err := s.CancelRun(ctx, testOwner, run.ID)
			canceled <- err
		}()
		<-observing
		synctest.Wait()
		due, sampled, err := s.store.NextCommandStop(ctx)
		check(t, err)
		if !due.After(sampled) {
			t.Fatal("foreground did not commit a lease before observation")
		}
		time.Sleep(due.Sub(sampled))
		synctest.Wait()
		select {
		case got := <-calls:
			if got != in.Attempt.ID {
				t.Fatalf("expiry stopped attempt %q, want %q", got, in.Attempt.ID)
			}
		default:
			t.Fatal("expired foreground lease left the worker asleep")
		}
		if got := readRun(t, s, run.ID); got.Status != RunCanceled || got.CommandStop != "confirmed" {
			t.Fatalf("reclaimed lease did not settle the original stop: %+v", got)
		}
		unblock()
		wantError(t, <-canceled, context.DeadlineExceeded)
		if len(calls) != 0 {
			t.Fatal("expired foreground call sent another stop")
		}
	})
}

func TestSharedStopQueuePausesAfterSlowDiscovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testOpen(t, "")
		probe := &stopWakeProbe{Store: s.store, before: func() { time.Sleep(120 * time.Millisecond) }}
		s.store = probe
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.commandStopLoop(ctx)
		}()
		defer func() { cancel(); <-done }()
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		if n := probe.reads.Load(); n != 1 {
			t.Fatalf("slow idle discovery did not wait before retry: %d reads", n)
		}
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if n := probe.reads.Load(); n != 2 {
			t.Fatalf("shared queue did not resume bounded peer discovery: %d reads", n)
		}
	})
}

func TestTimedOutCommandStopCannotConfirm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testOpen(t, "")
		s.stopClaim = func(ctx context.Context, _ CommandStopClaim) (bool, error) {
			<-ctx.Done()
			return true, nil
		}
		ctx := t.Context()
		task := makeTask(t, s, "manual", spec())
		run := makeRun(t, s, task, "run", nil)
		in := claimRun(t, s, run.ID)
		_, _, err := s.store.CancelRun(ctx, testOwner, run.ID)
		check(t, err)
		claim, err := s.store.ClaimCommandStop(ctx, run.ID, in.Attempt.ID)
		check(t, err)
		confirmed, err := s.performCommandStop(ctx, claim)
		check(t, err)
		if got := readRun(t, s, run.ID); confirmed || got.Status != RunCanceled || got.CommandStop != "pending" {
			t.Fatalf("timed-out stop was confirmed: %+v", got)
		}
	})
}

type stoppingRunner struct {
	programFunc
	stop func(identity.Actor, string, string) (bool, error)
}

func (r stoppingRunner) StopAttempt(_ context.Context, owner identity.Actor, workspace, attempt string) (bool, error) {
	return r.stop(owner, workspace, attempt)
}

func TestCancelRunRetriesExactAttemptAfterRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "cancel.db")
	s := testOpen(t, path, func(cfg *Config) {
		cfg.Runner = stoppingRunner{stop: func(identity.Actor, string, string) (bool, error) { return false, nil }}
	})
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", nil)
	input := claimRun(t, s, run.ID)
	canceled, err := s.CancelRun(ctx, testOwner, run.ID)
	check(t, err)
	if canceled.CommandStop != "pending" || canceled.Status != RunCanceled {
		t.Fatalf("cancellation without confirmation: %+v", canceled)
	}
	check(t, s.Close())

	calls := 0
	s = testOpen(t, path, func(cfg *Config) {
		cfg.Runner = stoppingRunner{stop: func(owner identity.Actor, workspace, attempt string) (bool, error) {
			if owner != testOwner || workspace != task.Spec.WorkspaceID || attempt != input.Attempt.ID {
				t.Fatalf("retry targeted owner=%v workspace=%q attempt=%q", owner, workspace, attempt)
			}
			calls++
			return true, nil
		}}
	})
	wantError(t, s.finishProgram(ctx, input, Outcome{Checkpoint: []byte("late")}, nil), ErrStaleAttempt)
	for range 2 {
		got, err := s.CancelRun(ctx, testOwner, run.ID)
		check(t, err)
		if got.Status != RunCanceled || got.CommandStop != "confirmed" || got.Checkpoint != nil || calls != 1 {
			t.Fatalf("replayed cancellation: %+v; issued %d interrupts", got, calls)
		}
	}
	check(t, s.Close())
	if got := readRun(t, testOpen(t, path), run.ID); got.CommandStop != "confirmed" || got.Status != RunCanceled {
		t.Fatalf("confirmed stop lost on reopen: %+v", got)
	}
}

func TestCancelRunAtDeadlineRetriesExactAttemptAfterRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "deadline.sqlite")
	var task Task
	var input AttemptInput
	calls := 0
	withStopper := func(cfg *Config) {
		cfg.Runner = stoppingRunner{stop: func(owner identity.Actor, workspace, attempt string) (bool, error) {
			if owner != testOwner || workspace != task.Spec.WorkspaceID || attempt != input.Attempt.ID {
				t.Fatalf("stop targeted owner=%v workspace=%q attempt=%q", owner, workspace, attempt)
			}
			calls++
			return calls > 1, nil
		}}
	}
	s := testOpen(t, path, withStopper)
	now := fixedClock(s)
	task = makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", nil)
	input = claimRun(t, s, run.ID)
	*now = run.Deadline
	got, err := s.CancelRun(ctx, testOwner, run.ID)
	check(t, err)
	if got.Status != RunDeadlineExceeded || got.CommandStop != "pending" || got.ActiveAttemptID != "" || calls != 1 {
		t.Fatalf("first cancellation: %+v; issued %d stops", got, calls)
	}
	attempts, err := s.ListAttempts(ctx, testOwner, run.ID)
	check(t, err)
	if len(attempts) != 1 || attempts[0].ID != input.Attempt.ID || attempts[0].Status != AttemptExpired {
		t.Fatalf("deadline changed attempt history: %+v", attempts)
	}
	check(t, s.Close())

	s = testOpen(t, path, withStopper)
	for range 2 {
		got, err = s.CancelRun(ctx, testOwner, run.ID)
		check(t, err)
		if got.Status != RunDeadlineExceeded || got.CommandStop != "confirmed" || calls != 2 {
			t.Fatalf("replayed cancellation: %+v; issued %d stops", got, calls)
		}
	}
}

func TestCancelRunDoesNotConfirmUntrackedCommandAfterRestart(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status RunStatus
		stop   string
	}{
		{name: "before_deadline", status: RunCanceled, stop: "unconfirmed"},
		{name: "at_deadline", status: RunDeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "untracked.db")
			s := testOpen(t, path)
			base := *fixedClock(s)
			task := makeTask(t, s, "task", spec())
			run := makeRun(t, s, task, "run", nil)
			claimRun(t, s, run.ID)
			// Adding a stopper on restart cannot make a launched command trackable.
			check(t, s.Close())
			s = testOpen(t, path, func(cfg *Config) {
				cfg.Runner = stoppingRunner{stop: func(identity.Actor, string, string) (bool, error) {
					t.Fatal("untracked command dispatched to a stopper")
					return false, nil
				}}
			})
			now := fixedClock(s)
			*now = base
			if tc.status == RunDeadlineExceeded {
				*now = run.Deadline
			}
			for range 2 {
				got, err := s.CancelRun(ctx, testOwner, run.ID)
				check(t, err)
				if got.Status != tc.status || got.CommandStop != tc.stop {
					t.Fatalf("untracked Run after restart: %+v", got)
				}
			}
		})
	}
}

func TestPendingCommandStopDispatchesOnRestart(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		name, finalState := "cancel", RunCanceled
		if deadline {
			name, finalState = "deadline", RunDeadlineExceeded
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "stop-restart.db")
			s, err := openServiceForTest(ctx, path, Config{
				Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil }),
			})
			check(t, err)
			t.Cleanup(func() { check(t, s.Close()) })
			// Simulate a store created before the introduction of stop leases.
			_, err = s.store.(*testSQLStore).db.ExecContext(ctx, "DROP TABLE execution_command_stop_dispatch")
			check(t, err)
			now := fixedClock(s)
			task := makeTask(t, s, "target", spec())
			run := makeRun(t, s, task, "run", nil)
			claimed, err := s.store.Claim(ctx, 2, true, time.Time{})
			check(t, err)
			if claimed.Run.ID != run.ID {
				t.Fatalf("unrelated launch claim: %+v", claimed)
			}
			if deadline {
				*now = run.Deadline
				check(t, s.store.Reconcile(ctx, time.Time{}))
			} else {
				_, _, err := s.store.CancelRun(ctx, testOwner, run.ID)
				check(t, err)
			}
			if got := readRun(t, s, run.ID); got.Status != finalState || got.CommandStop != "pending" {
				t.Fatalf("terminal run did not keep its exact stop pending: %+v", got)
			}
			otherSpec := spec()
			otherSpec.WorkspaceID = "other-workspace"
			other := makeRun(t, s, makeTask(t, s, "unrelated", otherSpec), "run", nil)
			otherInput, err := s.store.Claim(ctx, 2, true, time.Time{})
			check(t, err)
			if otherInput.Run.ID != other.ID {
				t.Fatalf("unrelated Run could not access freed capacity: %+v", otherInput)
			}
			check(t, s.Close())

			type observedStop struct {
				owner              identity.Actor
				workspace, attempt string
			}
			calls := make(chan observedStop, 4)
			s = testOpen(t, path, func(cfg *Config) {
				cfg.Runner = stoppingRunner{
					programFunc: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil }),
					stop: func(owner identity.Actor, workspace, attempt string) (bool, error) {
						calls <- observedStop{owner, workspace, attempt}
						return true, nil
					},
				}
			})
			*fixedClock(s) = *now
			check(t, s.Start(ctx))
			eventually(t, "persisted stop to reconcile without any new cancellation", func() bool {
				return readRun(t, s, run.ID).CommandStop == "confirmed"
			})
			check(t, s.Stop(ctx))
			want := observedStop{testOwner, task.Spec.WorkspaceID, claimed.Attempt.ID}
			select {
			case got := <-calls:
				if got != want || len(calls) != 0 {
					t.Fatalf("reconciliation called %+v (plus %d calls); want only %+v", got, len(calls), want)
				}
			default:
				t.Fatal("stop was confirmed without calling its adapter")
			}
			if got := readRun(t, s, other.ID); got.Status != RunRunning || got.ActiveAttemptID != otherInput.Attempt.ID || got.CommandStop != "" {
				t.Fatalf("reconciliation touched an unrelated attempt: %+v", got)
			}
			if got := readRun(t, s, run.ID); got.Status != finalState || got.CommandStop != "confirmed" {
				t.Fatalf("confirmation changed terminal outcome: %+v", got)
			}
		})
	}
}

func TestCommandStopLeaseAndCooldownSurviveRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "stop-lease.db")
	s := testOpen(t, path)
	now := fixedClock(s)
	task := makeTask(t, s, "task", spec())
	makePending := func(key string) (Run, ClaimedAttempt) {
		t.Helper()
		run := makeRun(t, s, task, key, nil)
		attempt, err := s.store.Claim(ctx, 1, true, time.Time{})
		check(t, err)
		if attempt.Run.ID != run.ID {
			t.Fatalf("claimed %+v, wanted %q", attempt, run.ID)
		}
		_, _, err = s.store.CancelRun(ctx, testOwner, run.ID)
		check(t, err)
		return run, attempt
	}
	run, attempt := makePending("first")
	original, err := s.store.ClaimCommandStop(ctx, run.ID, attempt.Attempt.ID)
	check(t, err)
	if original.AttemptID != attempt.Attempt.ID || original.Token == "" {
		t.Fatalf("missing exact stop lease: %+v", original)
	}
	check(t, s.Close())
	s = testOpen(t, path)
	*fixedClock(s) = *now
	duplicate, err := s.store.ClaimCommandStop(ctx, run.ID, attempt.Attempt.ID)
	check(t, err)
	if duplicate.RunID != "" {
		t.Fatalf("service restart bypassed active stop lease: %+v", duplicate)
	}
	*fixedClock(s) = now.Add(time.Minute)
	replacement, err := s.store.ClaimCommandStop(ctx, "", "")
	check(t, err)
	if replacement.RunID != run.ID || replacement.AttemptID != attempt.Attempt.ID || replacement.Token == original.Token {
		t.Fatalf("reclaimed wrong stop: %+v, original %+v", replacement, original)
	}
	wantError(t, s.store.SettleCommandStop(ctx, original, true), ErrStaleCommandStop)
	check(t, s.store.SettleCommandStop(ctx, replacement, false))
	other, otherAttempt := makePending("other")
	otherStop, err := s.store.ClaimCommandStop(ctx, "", "")
	check(t, err)
	if otherStop.RunID != other.ID || otherStop.AttemptID != otherAttempt.Attempt.ID {
		t.Fatalf("stop cooldown blocked another target: %+v", otherStop)
	}
	check(t, s.store.SettleCommandStop(ctx, otherStop, true))
	check(t, s.Close())
	s = testOpen(t, path)
	backoff := now.Add(time.Minute)
	*fixedClock(s) = backoff
	notDue, err := s.store.ClaimCommandStop(ctx, "", "")
	check(t, err)
	if notDue.RunID != "" || readRun(t, s, run.ID).CommandStop != "pending" {
		t.Fatalf("failed stop cooldown or pending state was lost: %+v", notDue)
	}
	*fixedClock(s) = backoff.Add(time.Minute)
	later, err := s.store.ClaimCommandStop(ctx, "", "")
	check(t, err)
	if later.RunID != run.ID || later.AttemptID != attempt.Attempt.ID {
		t.Fatalf("retry changed target: %+v", later)
	}
	check(t, s.store.SettleCommandStop(ctx, later, true))
	if got := readRun(t, s, run.ID); got.CommandStop != "confirmed" || got.Status != RunCanceled {
		t.Fatalf("stop confirmation not persisted: %+v", got)
	}
}
