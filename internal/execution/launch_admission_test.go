package execution

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func notSubmitted(in AttemptInput, reason AttemptReason) *AttemptNotSubmitted {
	return &AttemptNotSubmitted{
		Owner: in.Run.Owner, RunID: in.Run.ID, WorkspaceID: in.Spec.WorkspaceID,
		AttemptID: in.Attempt.ID, Reason: reason,
	}
}

func TestLaunchAdmissionDefersOnlyExactActiveAttempt(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "admission.db")
	configure := func(cfg *Config) {
		cfg.MaxConcurrent = 1
		cfg.Runner = programFunc(func(_ context.Context, in AttemptInput) (Outcome, error) {
			return Outcome{}, notSubmitted(in, AttemptAdmissionUnavailable)
		})
	}
	s := testOpen(t, path, configure)
	now := fixedClock(s)
	spec := signalSpec()
	spec.MaxFailures = 1
	task := makeTask(t, s, "task", spec)
	run := makeRun(t, s, task, "run", []byte("original input"))
	first := claimRun(t, s, run.ID)
	check(t, s.CheckpointAttempt(ctx, testOwner, run.ID, first.Attempt.ID, []byte("checkpoint")))
	check(t, s.PrepareWait(ctx, testOwner, run.ID, first.Attempt.ID, "wait"))
	_, err := s.acceptSignal(ctx, task, event(task, "signal"), Signal{RunID: run.ID, WaitKey: "wait", Payload: []byte("buffered")})
	check(t, err)
	check(t, s.ParkAttempt(ctx, testOwner, run.ID, first.Attempt.ID, "wait"))
	blocked := claimRun(t, s, run.ID)
	s.runProgram(ctx, blocked)
	got := readRun(t, s, run.ID)
	if got.Status != RunQueued || got.ActiveAttemptID != "" || got.Failures != 0 || got.AttemptCount != 2 || !got.Deadline.Equal(run.Deadline) || !got.ReadyAt.After(*now) {
		t.Fatalf("blocked launch changed retry budget, deadline, or active capacity: %+v", got)
	}
	if string(got.Checkpoint) != "checkpoint" || got.WaitKey != "wait" || string(got.Signal) != "buffered" || string(got.Input) != "original input" {
		t.Fatalf("blocked launch changed durable program data: %+v", got)
	}
	attempts, err := s.ListAttempts(ctx, testOwner, run.ID)
	check(t, err)
	if len(attempts) != 2 || attempts[1].ID != blocked.Attempt.ID || attempts[1].Reason != AttemptAdmissionUnavailable || attempts[1].Status != AttemptCanceled || !attempts[1].RetryEligibleAt.IsZero() {
		t.Fatalf("admission block was recorded as a program retry: %+v", attempts)
	}

	check(t, s.Close())
	s = testOpen(t, path, configure)
	*fixedClock(s) = *now
	other := testOwner
	other.SubjectID = "unaffected"
	otherTask, err := s.CreateTask(ctx, other, "unaffected", spec)
	check(t, err)
	otherRun := makeRun(t, s, otherTask, "run", nil)
	healthy := claimRun(t, s, otherRun.ID)
	check(t, s.finishProgram(ctx, healthy, Outcome{}, nil))
	in, err := s.claim(ctx, time.Time{})
	check(t, err)
	if in.Attempt.ID != "" {
		t.Fatalf("blocked run became runnable before its cooldown: %+v", in)
	}
	*fixedClock(s) = got.ReadyAt
	replacement := claimRun(t, s, run.ID)
	if replacement.Attempt.ID == blocked.Attempt.ID || replacement.Attempt.Number != 3 {
		t.Fatalf("admission reused its prior attempt: %+v", replacement.Attempt)
	}
	wantError(t, s.finishProgram(ctx, blocked, Outcome{}, notSubmitted(blocked, AttemptAdmissionDenied)), ErrStaleAttempt)
	check(t, s.finishProgram(ctx, replacement, Outcome{}, nil))
	if got := readRun(t, s, run.ID); got.Status != RunSucceeded || got.Failures != 0 || got.AttemptCount != 3 {
		t.Fatalf("late admission decision changed the replacement: %+v", got)
	}
}

func TestLaunchAdmissionDoesNotDeferAmbiguousResults(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  func(AttemptInput) error
	}{
		{"bare status", func(AttemptInput) error { return status.Error(codes.Unavailable, "disconnected") }},
		{"timeout", func(AttemptInput) error { return context.DeadlineExceeded }},
		{"other attempt", func(in AttemptInput) error {
			proof := notSubmitted(in, AttemptAdmissionDenied)
			proof.AttemptID = "different"
			return proof
		}},
		{"mixed evidence", func(in AttemptInput) error {
			return errors.Join(context.DeadlineExceeded, notSubmitted(in, AttemptAdmissionDenied))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testOpen(t, "")
			spec := spec()
			spec.MaxFailures = 1
			run := makeRun(t, s, makeTask(t, s, "task", spec), "run", nil)
			in := claimRun(t, s, run.ID)
			check(t, s.finishProgram(t.Context(), in, Outcome{}, tc.err(in)))
			if got := readRun(t, s, run.ID); got.Status != RunFailed || got.Failures != 1 {
				t.Fatalf("ambiguous outcome became a no-start deferral: %+v", got)
			}
		})
	}
}

func TestLaunchAdmissionDeferralDoesNotExtendRunDeadline(t *testing.T) {
	ctx := t.Context()
	s := testOpen(t, "")
	now := fixedClock(s)
	spec := spec()
	spec.RunTimeout = 500 * time.Millisecond
	run := makeRun(t, s, makeTask(t, s, "task", spec), "run", nil)
	in := claimRun(t, s, run.ID)
	check(t, s.finishProgram(ctx, in, Outcome{}, notSubmitted(in, AttemptAdmissionDenied)))
	*now = run.Deadline
	check(t, s.store.Reconcile(ctx, time.Time{}))
	if got := readRun(t, s, run.ID); got.Status != RunDeadlineExceeded || got.Failures != 0 || got.AttemptCount != 1 || !got.ReadyAt.Equal(run.Deadline) {
		t.Fatalf("admission block changed the deadline outcome: %+v", got)
	}
}
