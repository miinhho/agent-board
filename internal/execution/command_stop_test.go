package execution

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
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
