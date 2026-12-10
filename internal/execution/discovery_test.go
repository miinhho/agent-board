package execution

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestExecutionDiscovery(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			var store Store
			var err error
			if backend == "sqlite" {
				store, err = OpenSQLiteStore(ctx, filepath.Join(t.TempDir(), "discovery.sqlite"))
			} else {
				store, err = OpenServerStore(ctx, backend, dbtest.DSN(t, backend))
			}
			check(t, err)
			t.Cleanup(func() { check(t, store.Close()) })
			s, err := NewService(store, Config{Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil })})
			check(t, err)
			now := time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC)
			s.setTestClock(func() time.Time { return now })
			other := testOwner
			other.SubjectID = "another-owner"
			second := testOwner
			second.Namespace = "another-namespace"
			makeTask := func(actor identity.Actor, key, workspace string, argv ...string) Task {
				t.Helper()
				task, err := s.CreateTask(ctx, actor, key, TaskSpec{
					SignalSubscriptionID: key, SignalPublisher: actor.Principal,
					WorkspaceID: workspace, Argv: argv, Schedule: Schedule{Kind: ScheduleManual},
				})
				check(t, err)
				return task
			}
			executable := strings.Repeat("x", 260) + "/Éxample"
			first := makeTask(testOwner, "first", "Workspace", executable, "first argument")
			secondMatch := makeTask(testOwner, "second", "Workspace", executable, "second argument")
			_ = makeTask(other, "first", "Workspace", executable)
			_ = makeTask(second, "first", "Workspace", executable)
			now = now.Add(time.Second)
			makeTask(testOwner, "legacy", "Workspace\x00legacy", executable)
			for i := range maxDiscoveryPage - 1 {
				makeTask(testOwner, fmt.Sprint(i), "workspace", executable)
			}
			items, token, err := s.ListTasks(ctx, testOwner, "Workspace", "", 1)
			check(t, err)
			if len(items) != 0 || token == "" {
				t.Fatalf("nonmatching scan should continue: %+v, %q", items, token)
			}
			for _, outsider := range []identity.Actor{other, second} {
				_, _, err := s.ListTasks(ctx, outsider, "Workspace", token, 1)
				wantError(t, err, ErrInvalid)
			}
			_, _, err = s.ListTasks(ctx, testOwner, "workspace", token, 1)
			wantError(t, err, ErrInvalid)
			want := []string{first.ID, secondMatch.ID}
			slices.Sort(want)
			slices.Reverse(want)
			for i, id := range want {
				items, token, err = s.ListTasks(ctx, testOwner, "Workspace", token, 1)
				check(t, err)
				if len(items) != 1 || items[0].ID != id || items[0].Executable != strings.Repeat("x", 253)+"…" || (token == "") != (i == len(want)-1) {
					t.Fatalf("page %d lost a match: %+v, %q", i, items, token)
				}
			}

			makeTask(testOwner, "argument-only", "Workspace", "another", "Éxample")
			items, token, err = s.SearchTasks(ctx, testOwner, "Workspace", " ÉXAMPLE ", "", 1)
			check(t, err)
			if len(items) != 0 || token == "" {
				t.Fatalf("bounded search should continue after nonmatches: %+v, %q", items, token)
			}
			for _, outsider := range []identity.Actor{other, second} {
				_, _, err := s.SearchTasks(ctx, outsider, "Workspace", "éxample", token, 1)
				wantError(t, err, ErrInvalid)
			}
			_, _, err = s.SearchTasks(ctx, testOwner, "Workspace", "another", token, 1)
			wantError(t, err, ErrInvalid)
			_, _, err = s.SearchTasks(ctx, testOwner, "workspace", "éxample", token, 1)
			wantError(t, err, ErrInvalid)
			_, _, err = s.ListTasks(ctx, testOwner, "Workspace", token, 1)
			wantError(t, err, ErrInvalid)
			for i, id := range want {
				items, token, err = s.SearchTasks(ctx, testOwner, "Workspace", "éxample", token, 1)
				check(t, err)
				if len(items) != 1 || items[0].ID != id || (token == "") != (i == len(want)-1) {
					t.Fatalf("search page %d lost a match: %+v, %q", i, items, token)
				}
			}

			one, err := s.StartRun(ctx, testOwner, first.ID, "one", []byte("input"))
			check(t, err)
			claimed := claimRun(t, s, one.ID)
			wait := strings.Repeat("é", maxSummaryWaitKey/2+1)
			check(t, s.CheckpointAttempt(ctx, testOwner, one.ID, claimed.Attempt.ID, []byte("checkpoint")))
			check(t, s.PrepareWait(ctx, testOwner, one.ID, claimed.Attempt.ID, wait))
			check(t, s.ParkAttempt(ctx, testOwner, one.ID, claimed.Attempt.ID, wait))
			two, err := s.StartRun(ctx, testOwner, secondMatch.ID, "two", nil)
			check(t, err)
			summary, err := s.GetRunSummary(ctx, testOwner, one.ID)
			check(t, err)
			if summary.ID != one.ID || summary.Status != RunWaiting || !summary.HasCheckpoint || !summary.WaitKeyOmitted || summary.WaitKey != "" {
				t.Fatalf("unexpected waiting summary: %+v", summary)
			}
			runs, parents, next, err := s.ListRunSummaries(ctx, testOwner, "", "", 1)
			check(t, err)
			if len(runs) != 1 || next == "" || len(parents) != 1 || parents[0].ID != runs[0].TaskID {
				t.Fatalf("missing first run page: %+v, %q", runs, next)
			}
			_, _, _, err = s.ListRunSummaries(ctx, testOwner, first.ID, next, 1)
			wantError(t, err, ErrInvalid)
			for _, outsider := range []identity.Actor{other, second} {
				_, _, _, err = s.ListRunSummaries(ctx, outsider, "", next, 1)
				wantError(t, err, ErrInvalid)
				_, err = s.GetRunSummary(ctx, outsider, one.ID)
				wantError(t, err, ErrNotFound)
			}
			firstID := runs[0].ID
			runs, _, next, err = s.ListRunSummaries(ctx, testOwner, "", next, 1)
			check(t, err)
			if len(runs) != 1 || firstID != max(one.ID, two.ID) || runs[0].ID != min(one.ID, two.ID) || next != "" {
				t.Fatalf("run page skipped or duplicated a timestamp tie: %s, %+v, %q", firstID, runs, next)
			}
			runs, _, _, err = s.ListRunSummaries(ctx, testOwner, first.ID, "", 1)
			check(t, err)
			if len(runs) != 1 || runs[0].ID != one.ID {
				t.Fatalf("task history included an unrelated Run: %+v", runs)
			}
			_, err = s.StartRun(ctx, testOwner, first.ID, "three", nil)
			check(t, err)
			runs, parents, next, err = s.ListRunSummaries(ctx, testOwner, "", "", 3)
			check(t, err)
			parentIDs := make([]string, 0, len(parents))
			for _, parent := range parents {
				parentIDs = append(parentIDs, parent.ID)
			}
			slices.Sort(parentIDs)
			if len(runs) != 3 || next != "" || !slices.Equal(parentIDs, []string{min(first.ID, secondMatch.ID), max(first.ID, secondMatch.ID)}) {
				t.Fatalf("parents were not scoped and deduplicated: %+v, %+v", runs, parents)
			}
		})
	}
}

func TestAttemptDiscovery(t *testing.T) {
	s := testOpen(t, "")
	ctx := t.Context()
	now := fixedClock(s)
	spec := signalSpec()
	spec.RetryDelay = 2 * time.Second
	task := makeTask(t, s, "attempt-discovery", spec)
	run, err := s.StartRun(ctx, testOwner, task.ID, "explain", nil)
	check(t, err)
	read := func() []Attempt {
		t.Helper()
		attempts, err := s.ListAttempts(ctx, testOwner, run.ID)
		check(t, err)
		return attempts
	}
	if attempts := read(); len(attempts) != 0 {
		t.Fatalf("unclaimed Run has Attempts: %+v", attempts)
	}
	other := testOwner
	other.Namespace = "different"
	_, err = s.ListAttempts(ctx, other, run.ID)
	wantError(t, err, ErrNotFound)
	first := claimRun(t, s, run.ID)
	if attempts := read(); len(attempts) != 1 || attempts[0].StartedAt.IsZero() || !attempts[0].FinishedAt.IsZero() {
		t.Fatalf("active Attempt times: %+v", attempts)
	}
	check(t, s.PrepareWait(ctx, testOwner, run.ID, first.Attempt.ID, "resume"))
	*now = now.Add(time.Second)
	check(t, s.ParkAttempt(ctx, testOwner, run.ID, first.Attempt.ID, "resume"))
	_, err = s.acceptSignal(ctx, task, event(task, "wake"), Signal{RunID: run.ID, WaitKey: "resume"})
	check(t, err)
	second := claimRun(t, s, run.ID)
	*now = now.Add(time.Second)
	_, err = s.store.CompleteAttempt(ctx, second, Outcome{ExitCode: 23}, nil)
	check(t, err)
	attempts := read()
	if len(attempts) != 2 || attempts[0].Number != 1 || attempts[0].ResumedAsAttempt != 2 ||
		attempts[0].RetriedAsAttempt != 0 || attempts[1].Number != 2 ||
		attempts[1].Reason != AttemptNonzeroExit || !attempts[1].RetryEligibleAt.Equal(now.Add(spec.RetryDelay)) ||
		attempts[1].FinishedAt.Sub(attempts[1].StartedAt) != time.Second {
		t.Fatalf("resume or current retry attributed to wrong Attempt: %+v", attempts)
	}
	*now = now.Add(spec.RetryDelay)
	third := claimRun(t, s, run.ID)
	_, err = s.store.CompleteAttempt(ctx, third, Outcome{}, nil)
	check(t, err)
	attempts = read()
	if len(attempts) != 3 || attempts[0].ResumedAsAttempt != 2 || attempts[1].RetriedAsAttempt != 3 ||
		!attempts[1].RetryEligibleAt.IsZero() || attempts[2].Status != AttemptSucceeded {
		t.Fatalf("historical retry or resume lost: %+v", attempts)
	}
	store := s.store.(*sqlStore)
	_, err = store.ExecContext(ctx, `UPDATE execution_attempts SET error = ? WHERE id = ?`, "legacy provider text", store.value(second.Attempt.ID))
	check(t, err)
	attempts = read()
	if attempts[1].Reason != "" || attempts[1].RetriedAsAttempt != 0 {
		t.Fatalf("unknown reason inferred from state: %+v", attempts[1])
	}

	run, err = s.StartRun(ctx, testOwner, task.ID, "deadline", nil)
	check(t, err)
	*now = run.Deadline.Add(-time.Second)
	failed := claimRun(t, s, run.ID)
	_, err = s.store.CompleteAttempt(ctx, failed, Outcome{ExitCode: 9}, nil)
	check(t, err)
	attempts = read()
	if len(attempts) != 1 || attempts[0].Reason != AttemptNonzeroExit || !attempts[0].RetryEligibleAt.IsZero() {
		t.Fatalf("deadline-capped retry was presented as eligible: %+v", attempts)
	}
	_, err = s.CancelRun(ctx, testOwner, run.ID)
	check(t, err)
	if attempts = read(); attempts[0].Reason != AttemptNonzeroExit {
		t.Fatalf("cancel without an active Attempt changed history: %+v", attempts)
	}

	run, err = s.StartRun(ctx, testOwner, task.ID, "late-read", nil)
	check(t, err)
	failed = claimRun(t, s, run.ID)
	_, err = s.store.CompleteAttempt(ctx, failed, Outcome{}, fmt.Errorf("private provider failure"))
	check(t, err)
	attempts = read()
	if len(attempts) != 1 || attempts[0].Reason != AttemptRunnerError || attempts[0].RetryEligibleAt.IsZero() {
		t.Fatalf("uncapped retry did not record eligibility: %+v", attempts)
	}
	*now = run.Deadline
	if attempts = read(); !attempts[0].RetryEligibleAt.IsZero() || attempts[0].Reason != AttemptRunnerError {
		t.Fatalf("queue still claimed eligibility at the Run deadline: %+v", attempts)
	}
}
