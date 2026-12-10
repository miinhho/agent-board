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
			makeTask := func(actor identity.Actor, key, workspace string) Task {
				t.Helper()
				task, err := s.CreateTask(ctx, actor, key, TaskSpec{
					SignalSubscriptionID: key, SignalPublisher: actor.Principal,
					WorkspaceID: workspace, Argv: []string{"example"}, Schedule: Schedule{Kind: ScheduleManual},
				})
				check(t, err)
				return task
			}
			first := makeTask(testOwner, "first", "Workspace")
			secondMatch := makeTask(testOwner, "second", "Workspace")
			_ = makeTask(other, "first", "Workspace")
			_ = makeTask(second, "first", "Workspace")
			now = now.Add(time.Second)
			makeTask(testOwner, "legacy", "Workspace\x00legacy")
			for i := range maxDiscoveryPage - 1 {
				makeTask(testOwner, fmt.Sprint(i), "workspace")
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
				if len(items) != 1 || items[0].ID != id || items[0].Executable != "example" || (token == "") != (i == len(want)-1) {
					t.Fatalf("page %d lost a match: %+v, %q", i, items, token)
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
			runs, next, err := s.ListRunSummaries(ctx, testOwner, "", "", 1)
			check(t, err)
			if len(runs) != 1 || next == "" {
				t.Fatalf("missing first run page: %+v, %q", runs, next)
			}
			_, _, err = s.ListRunSummaries(ctx, testOwner, first.ID, next, 1)
			wantError(t, err, ErrInvalid)
			for _, outsider := range []identity.Actor{other, second} {
				_, _, err = s.ListRunSummaries(ctx, outsider, "", next, 1)
				wantError(t, err, ErrInvalid)
				_, err = s.GetRunSummary(ctx, outsider, one.ID)
				wantError(t, err, ErrNotFound)
			}
			firstID := runs[0].ID
			runs, next, err = s.ListRunSummaries(ctx, testOwner, "", next, 1)
			check(t, err)
			if len(runs) != 1 || firstID != max(one.ID, two.ID) || runs[0].ID != min(one.ID, two.ID) || next != "" {
				t.Fatalf("run page skipped or duplicated a timestamp tie: %s, %+v, %q", firstID, runs, next)
			}
			runs, _, err = s.ListRunSummaries(ctx, testOwner, first.ID, "", 1)
			check(t, err)
			if len(runs) != 1 || runs[0].ID != one.ID {
				t.Fatalf("task history included an unrelated Run: %+v", runs)
			}
		})
	}
}
