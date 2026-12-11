package storage

import (
	"context"
	"fmt"
	"github.com/miinhho/agent-board/internal/execution"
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
			var path, dsn string
			if backend == "sqlite" {
				path = filepath.Join(t.TempDir(), "discovery.sqlite")
			} else {
				dsn = dbtest.DSN(t, backend)
			}
			open := func() execution.Store {
				t.Helper()
				var store execution.Store
				var err error
				if backend == "sqlite" {
					store, err = OpenSQLiteStore(ctx, path)
				} else {
					store, err = OpenServerStore(ctx, backend, dsn)
				}
				check(t, err)
				return store
			}
			store := open()
			t.Cleanup(func() { check(t, store.Close()) })
			now := time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC)
			service := func() *serviceFixture {
				t.Helper()
				s, err := newServiceFixture(store, execution.Config{Runner: programFunc(func(context.Context, execution.AttemptInput) (execution.Outcome, error) {
					return execution.Outcome{}, nil
				})})
				check(t, err)
				s.setTestClock(func() time.Time { return now })
				return s
			}
			s := service()
			other := testOwner
			other.SubjectID = "another-owner"
			second := testOwner
			second.Namespace = "another-namespace"
			makeTask := func(actor identity.Actor, key, workspace string, argv ...string) execution.Task {
				t.Helper()
				task, err := s.CreateTask(ctx, actor, key, execution.TaskSpec{
					SignalSubscriptionID: key, SignalPublisher: actor.Principal,
					WorkspaceID: workspace, Argv: argv, Schedule: execution.Schedule{Kind: execution.ScheduleManual},
				})
				check(t, err)
				return task
			}
			executable := strings.Repeat("x", 260) + "/Éxample/ΟΣ/Straße"
			first := makeTask(testOwner, "first", "Workspace", executable, "first argument")
			secondMatch := makeTask(testOwner, "second", "Workspace", executable, "second argument")
			_ = makeTask(other, "first", "Workspace", executable)
			_ = makeTask(second, "first", "Workspace", executable)
			now = now.Add(time.Second)
			makeTask(testOwner, "legacy", "Workspace\x00legacy", executable)
			for i := range execution.MaxDiscoveryPage - 1 {
				makeTask(testOwner, fmt.Sprint(i), "workspace", executable)
			}

			// Simulate a populated namespace-v1 store created before the index shipped.
			drop := `DROP INDEX ` + taskDiscoveryIndex
			if backend == "mysql" {
				drop += ` ON execution_tasks`
			}
			_, err := store.(*sqlStore).ExecContext(ctx, drop)
			check(t, err)
			check(t, store.Close())
			store = open()
			s = service()
			if backend == "sqlite" {
				assertSQLiteTaskSeek(t, store.(*sqlStore), testOwner, first)
			}
			items, token, err := s.ListTasks(ctx, testOwner, "Workspace", "", 1)
			check(t, err)
			if len(items) != 0 || token == "" {
				t.Fatalf("nonmatching scan should continue: %+v, %q", items, token)
			}
			for _, outsider := range []identity.Actor{other, second} {
				_, _, err := s.ListTasks(ctx, outsider, "Workspace", token, 1)
				wantError(t, err, execution.ErrInvalid)
			}
			_, _, err = s.ListTasks(ctx, testOwner, "workspace", token, 1)
			wantError(t, err, execution.ErrInvalid)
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

			makeTask(testOwner, "argument-only", "Workspace", "another", "ΟΣ/STRASSE")
			items, token, err = s.SearchTasks(ctx, testOwner, "Workspace", " ΟΣ/STRASSE ", "", 1)
			check(t, err)
			if len(items) != 0 || token == "" {
				t.Fatalf("bounded search should continue after nonmatches: %+v, %q", items, token)
			}
			for _, outsider := range []identity.Actor{other, second} {
				_, _, err := s.SearchTasks(ctx, outsider, "Workspace", "ος/straße", token, 1)
				wantError(t, err, execution.ErrInvalid)
			}
			_, _, err = s.SearchTasks(ctx, testOwner, "Workspace", "another", token, 1)
			wantError(t, err, execution.ErrInvalid)
			_, _, err = s.SearchTasks(ctx, testOwner, "workspace", "ος/straße", token, 1)
			wantError(t, err, execution.ErrInvalid)
			_, _, err = s.ListTasks(ctx, testOwner, "Workspace", token, 1)
			wantError(t, err, execution.ErrInvalid)
			for i, id := range want {
				items, token, err = s.SearchTasks(ctx, testOwner, "Workspace", "ος/straße", token, 1)
				check(t, err)
				if len(items) != 1 || items[0].ID != id || (token == "") != (i == len(want)-1) {
					t.Fatalf("search page %d lost a match: %+v, %q", i, items, token)
				}
			}
			// Keep the folding witness in the first scan regardless of Task ID order.
			now = now.Add(time.Second)
			expanded := makeTask(testOwner, "expanded-fold", "exact", strings.Repeat("ⱥ", 171))
			items, _, err = s.SearchTasks(ctx, testOwner, "exact", "\t"+strings.Repeat("Ⱥ", 171)+" ", "", 1)
			check(t, err)
			if len(items) != 1 || items[0].ID != expanded.ID {
				t.Fatalf("case folding rejected an input within the UTF-8 limit: %+v", items)
			}
			_, _, err = s.SearchTasks(ctx, testOwner, "exact", strings.Repeat("Ⱥ", 257), "", 1)
			wantError(t, err, execution.ErrInvalid)

			one, err := s.StartRun(ctx, testOwner, first.ID, "one", []byte("input"))
			check(t, err)
			claimed := claimRun(t, s, one.ID)
			wait := strings.Repeat("é", execution.MaxSummaryWaitKey/2+1)
			check(t, s.CheckpointAttempt(ctx, testOwner, one.ID, claimed.Attempt.ID, []byte("checkpoint")))
			check(t, s.PrepareWait(ctx, testOwner, one.ID, claimed.Attempt.ID, wait))
			check(t, s.ParkAttempt(ctx, testOwner, one.ID, claimed.Attempt.ID, wait))
			two, err := s.StartRun(ctx, testOwner, secondMatch.ID, "two", nil)
			check(t, err)
			summary, err := s.GetRunSummary(ctx, testOwner, one.ID)
			check(t, err)
			if summary.ID != one.ID || summary.Status != execution.RunWaiting || !summary.HasCheckpoint || !summary.WaitKeyOmitted || summary.WaitKey != "" {
				t.Fatalf("unexpected waiting summary: %+v", summary)
			}
			runs, parents, next, err := s.ListRunSummaries(ctx, testOwner, "", "", 1)
			check(t, err)
			if len(runs) != 1 || next == "" || len(parents) != 1 || parents[0].ID != runs[0].TaskID {
				t.Fatalf("missing first run page: %+v, %q", runs, next)
			}
			_, _, _, err = s.ListRunSummaries(ctx, testOwner, first.ID, next, 1)
			wantError(t, err, execution.ErrInvalid)
			for _, outsider := range []identity.Actor{other, second} {
				_, _, _, err = s.ListRunSummaries(ctx, outsider, "", next, 1)
				wantError(t, err, execution.ErrInvalid)
				_, err = s.GetRunSummary(ctx, outsider, one.ID)
				wantError(t, err, execution.ErrNotFound)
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

func assertSQLiteTaskSeek(t *testing.T, store *sqlStore, actor identity.Actor, after execution.Task) {
	t.Helper()
	for _, cursor := range []string{"", after.ID} {
		stmt, args := store.taskDiscoveryQuery(actor, micros(after.CreatedAt), cursor, execution.MaxDiscoveryPage+1)
		rows, err := store.QueryContext(t.Context(), `EXPLAIN QUERY PLAN `+stmt, args...)
		check(t, err)
		var details []string
		for rows.Next() {
			var step, parent, unused int
			var detail string
			check(t, rows.Scan(&step, &parent, &unused, &detail))
			details = append(details, detail)
		}
		check(t, rows.Err())
		check(t, rows.Close())
		plan := strings.Join(details, "; ")
		t.Log(plan)
		if !strings.Contains(plan, "SEARCH execution_tasks USING INDEX "+taskDiscoveryIndex) ||
			!strings.Contains(plan, "namespace=? AND owner=?") ||
			strings.Contains(plan, "TEMP B-TREE") ||
			(cursor != "" && !strings.Contains(plan, "(created_at,id)<")) {
			t.Fatalf("Task discovery did not seek in scope and order: %s", plan)
		}
	}
}

func TestAttemptDiscovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempt-discovery.sqlite")
	s := testOpen(t, path)
	ctx := t.Context()
	now := fixedClock(s)
	spec := signalSpec()
	spec.RetryDelay = 2 * time.Second
	task := makeTask(t, s, "attempt-discovery", spec)
	run, err := s.StartRun(ctx, testOwner, task.ID, "explain", nil)
	check(t, err)
	read := func() []execution.Attempt {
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
	wantError(t, err, execution.ErrNotFound)
	first := claimRun(t, s, run.ID)
	if attempts := read(); len(attempts) != 1 || attempts[0].StartedAt.IsZero() || !attempts[0].FinishedAt.IsZero() {
		t.Fatalf("active Attempt times: %+v", attempts)
	}
	check(t, s.PrepareWait(ctx, testOwner, run.ID, first.Attempt.ID, "resume"))
	*now = now.Add(time.Second)
	check(t, s.ParkAttempt(ctx, testOwner, run.ID, first.Attempt.ID, "resume"))
	_, err = s.acceptSignal(ctx, task, event(task, "wake"), execution.Signal{RunID: run.ID, WaitKey: "resume"})
	check(t, err)
	second := claimRun(t, s, run.ID)
	*now = now.Add(time.Second)
	_, err = s.store.CompleteAttempt(ctx, second, execution.Outcome{ExitCode: 23}, nil)
	check(t, err)
	attempts := read()
	if len(attempts) != 2 || attempts[0].Number != 1 || attempts[0].ResumedAsAttempt != 2 ||
		attempts[0].RetriedAsAttempt != 0 || attempts[1].Number != 2 ||
		attempts[1].Reason != execution.AttemptNonzeroExit || !attempts[1].RetryEligibleAt.Equal(now.Add(spec.RetryDelay)) ||
		attempts[1].FinishedAt.Sub(attempts[1].StartedAt) != time.Second {
		t.Fatalf("resume or current retry attributed to wrong Attempt: %+v", attempts)
	}
	*now = now.Add(spec.RetryDelay)
	third := claimRun(t, s, run.ID)
	_, err = s.store.CompleteAttempt(ctx, third, execution.Outcome{}, nil)
	check(t, err)
	check(t, s.Close())
	s = testOpen(t, path)
	s.setTestClock(func() time.Time { return *now })
	attempts = read()
	if len(attempts) != 3 || attempts[0].ResumedAsAttempt != 2 ||
		attempts[1].ID != second.Attempt.ID || attempts[1].Reason != execution.AttemptNonzeroExit ||
		attempts[1].ExitCode == nil || *attempts[1].ExitCode != 23 || attempts[1].RetriedAsAttempt != 3 ||
		!attempts[1].RetryEligibleAt.IsZero() || attempts[2].Status != execution.AttemptSucceeded {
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
	_, err = s.store.CompleteAttempt(ctx, failed, execution.Outcome{ExitCode: 9}, nil)
	check(t, err)
	attempts = read()
	if len(attempts) != 1 || attempts[0].Reason != execution.AttemptNonzeroExit || !attempts[0].RetryEligibleAt.IsZero() {
		t.Fatalf("deadline-capped retry was presented as eligible: %+v", attempts)
	}
	_, err = s.CancelRun(ctx, testOwner, run.ID)
	check(t, err)
	if attempts = read(); attempts[0].Reason != execution.AttemptNonzeroExit {
		t.Fatalf("cancel without an active Attempt changed history: %+v", attempts)
	}

	run, err = s.StartRun(ctx, testOwner, task.ID, "late-read", nil)
	check(t, err)
	failed = claimRun(t, s, run.ID)
	_, err = s.store.CompleteAttempt(ctx, failed, execution.Outcome{}, fmt.Errorf("private provider failure"))
	check(t, err)
	attempts = read()
	if len(attempts) != 1 || attempts[0].Reason != execution.AttemptRunnerError || attempts[0].RetryEligibleAt.IsZero() {
		t.Fatalf("uncapped retry did not record eligibility: %+v", attempts)
	}
	*now = run.Deadline
	if attempts = read(); !attempts[0].RetryEligibleAt.IsZero() || attempts[0].Reason != execution.AttemptRunnerError {
		t.Fatalf("queue still claimed eligibility at the Run deadline: %+v", attempts)
	}
}
