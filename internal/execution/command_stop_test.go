package execution

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type stoppingRunner struct {
	programFunc
	stop func(identity.Principal, string, string) (bool, error)
}

func (r stoppingRunner) StopAttempt(_ context.Context, owner identity.Principal, workspace, attempt string) (bool, error) {
	return r.stop(owner, workspace, attempt)
}

func TestCancelRunRetriesExactAttemptAfterRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "cancel.db")
	s := testOpen(t, path, func(cfg *Config) {
		cfg.Runner = stoppingRunner{stop: func(identity.Principal, string, string) (bool, error) { return false, nil }}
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
		cfg.Runner = stoppingRunner{stop: func(owner identity.Principal, workspace, attempt string) (bool, error) {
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

func TestCancelRunDoesNotConfirmLegacyUntrackedCommand(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	s := testOpen(t, path)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", nil)
	claimRun(t, s, run.ID)
	// The original schema knew the attempt ID but did not register a provider command.
	_, err := s.store.(*sqliteStore).db.ExecContext(ctx, `ALTER TABLE execution_attempts DROP COLUMN command_tracked`)
	check(t, err)
	check(t, s.Close())
	s = testOpen(t, path, func(cfg *Config) {
		cfg.Runner = stoppingRunner{stop: func(identity.Principal, string, string) (bool, error) {
			t.Fatal("untracked command treated as a new launch that can be fenced")
			return false, nil
		}}
	})
	for range 2 {
		got, err := s.CancelRun(ctx, testOwner, run.ID)
		check(t, err)
		if got.Status != RunCanceled || got.CommandStop != "unconfirmed" {
			t.Fatalf("legacy Run after upgrade: %+v", got)
		}
	}
}
