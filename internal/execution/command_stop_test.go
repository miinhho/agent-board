package execution

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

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
			// Populate the previous SQLite layout, before any dispatch table exists.
			db, err := schemainit.OpenSQLite(ctx, path, "execution", sqliteSchema)
			check(t, err)
			t.Cleanup(func() { check(t, db.Close()) })
			s, err := NewService(&sqlStore{queries: queries{conn: db}, db: db}, Config{
				Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil }),
			})
			check(t, err)
			now := fixedClock(s)
			task := makeTask(t, s, "target", spec())
			run := makeRun(t, s, task, "run", nil)
			claimed, err := s.store.Claim(ctx, 2, true)
			check(t, err)
			if claimed.Run.ID != run.ID {
				t.Fatalf("unrelated launch claim: %+v", claimed)
			}
			if deadline {
				*now = run.Deadline
				check(t, s.store.Reconcile(ctx))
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
			otherInput, err := s.store.Claim(ctx, 2, true)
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
		attempt, err := s.store.Claim(ctx, 1, true)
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
	*fixedClock(s) = now.Add(commandStopLease)
	replacement, err := s.store.ClaimCommandStop(ctx, "", "")
	check(t, err)
	if replacement.RunID != run.ID || replacement.AttemptID != attempt.Attempt.ID || replacement.Token == original.Token {
		t.Fatalf("reclaimed wrong stop: %+v, original %+v", replacement, original)
	}
	wantError(t, s.store.SettleCommandStop(ctx, original, true), errStaleCommandStop)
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
	backoff := now.Add(commandStopLease)
	*fixedClock(s) = backoff
	notDue, err := s.store.ClaimCommandStop(ctx, "", "")
	check(t, err)
	if notDue.RunID != "" || readRun(t, s, run.ID).CommandStop != "pending" {
		t.Fatalf("failed stop cooldown or pending state was lost: %+v", notDue)
	}
	*fixedClock(s) = backoff.Add(commandStopCooldown)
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
