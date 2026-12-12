package execution

import (
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestCalendarRecurrenceCoalescesAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "calendar.sqlite")
	s := testOpen(t, path)
	now := fixedClock(s)
	first := time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC)
	*now = first
	request := spec()
	request.Schedule = Schedule{Kind: ScheduleRecurring, Cron: "  0\t9 * * MON  "}
	task := makeTask(t, s, "calendar", request)
	request.Schedule.Cron = "0 9 * * MON"
	if replay := makeTask(t, s, "calendar", request); replay.ID != task.ID {
		t.Fatalf("normalized retry returned another Task: %s, want %s", replay.ID, task.ID)
	}
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	runs, err := s.ListRuns(t.Context(), testOwner, task.ID)
	check(t, err)
	if len(runs) != 0 {
		t.Fatalf("cron fired at its exact creation minute: %+v", runs)
	}
	*now = first.AddDate(0, 0, 7)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	check(t, s.Close())

	s = testOpen(t, path)
	now = fixedClock(s)
	last := first.AddDate(70, 0, 0)
	for last.Weekday() != time.Monday {
		last = last.AddDate(0, 0, 1)
	}
	*now = last.Add(2 * time.Minute)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	*now = last.AddDate(0, 0, 7)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	runs, err = s.ListRuns(t.Context(), testOwner, task.ID)
	check(t, err)
	want := []time.Time{first.AddDate(0, 0, 7), last, *now}
	var got []time.Time
	for _, run := range runs {
		got = append(got, run.ReadyAt)
		if !run.Deadline.Equal(run.ReadyAt.Add(request.RunTimeout)) {
			t.Fatalf("deadline %v did not start at scheduled slot %v", run.Deadline, run.ReadyAt)
		}
	}
	if !slices.Equal(got, want) || runs[1].Status != RunDeadlineExceeded {
		t.Fatalf("recorded occurrences = %+v, want slots %v and latest missed Run expired", runs, want)
	}
}

func TestCalendarRecurrenceCrossesCenturyLeapGap(t *testing.T) {
	s := testOpen(t, "")
	now := fixedClock(s)
	*now = time.Date(2092, 2, 28, 0, 0, 0, 0, time.UTC)
	request := spec()
	request.Schedule = Schedule{Kind: ScheduleRecurring, Cron: "0 0 29 2 *"}
	task := makeTask(t, s, "leap", request)
	*now = time.Date(2103, 3, 1, 0, 0, 0, 0, time.UTC)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	*now = time.Date(2104, 2, 28, 23, 59, 59, 0, time.UTC)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	*now = now.Add(time.Second)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	runs, err := s.ListRuns(t.Context(), testOwner, task.ID)
	check(t, err)
	latestMissed := time.Date(2096, 2, 29, 0, 0, 0, 0, time.UTC)
	if len(runs) != 2 || !runs[0].ReadyAt.Equal(latestMissed) || !runs[1].ReadyAt.Equal(*now) {
		t.Fatalf("leap-day occurrences = %+v; want coalesced slot %v and next slot %v", runs, latestMissed, *now)
	}
}

func TestCalendarExhaustionPreservesTaskReplay(t *testing.T) {
	s := testOpen(t, "")
	now := fixedClock(s)
	*now = time.Date(9999, 12, 31, 23, 58, 0, 0, time.UTC)
	request := spec()
	request.RunTimeout = 30 * time.Second
	request.Schedule = Schedule{Kind: ScheduleRecurring, Cron: "* * * * *"}
	task := makeTask(t, s, "last", request)
	*now = now.Add(time.Minute)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	runs, err := s.ListRuns(t.Context(), testOwner, task.ID)
	check(t, err)
	if len(runs) != 1 || !runs[0].ReadyAt.Equal(*now) || !runs[0].Deadline.Equal(now.Add(30*time.Second)) {
		t.Fatalf("invalid last representable occurrence: %+v", runs)
	}
	*now = now.Add(time.Second)
	if replay := makeTask(t, s, "last", request); replay.ID != task.ID {
		t.Fatalf("exhausted recurrence could not replay: %v", replay)
	}
	_, err = s.CreateTask(t.Context(), testOwner, "another", request)
	wantError(t, err, ErrInvalid)
}

func TestCalendarReplaysStoredInterval(t *testing.T) {
	s := testOpen(t, "")
	anchor := time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC)
	const stored = `{"WorkspaceID":"workspace","Argv":["program","argument"],"Schedule":{"Kind":"recurring","At":"2030-01-07T09:00:00Z","Every":60000000000},"SignalSubscriptionID":"","SignalPublisher":{"SubjectID":"","Kind":""},"RunTimeout":60000000000,"AttemptTimeout":10000000000,"RetryDelay":0,"MaxFailures":3}`
	_, err := s.store.(*testSQLStore).db.ExecContext(t.Context(), `INSERT INTO execution_tasks (id, namespace, owner, request_key, spec, created_at, subscription, next_at) VALUES (?, ?, ?, ?, ?, ?, '', ?)`,
		"stored-task", testOwner.Namespace, testOwner.SubjectID, "calendar", []byte(stored), micros(anchor), micros(anchor))
	check(t, err)
	request := spec()
	request.Schedule = Schedule{Kind: ScheduleRecurring, At: anchor, Every: time.Minute}
	if got := makeTask(t, s, "calendar", request); got.ID != "stored-task" {
		t.Fatalf("interval replay changed the persisted Task: %+v", got)
	}
}
