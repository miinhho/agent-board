package execution

import (
	"path/filepath"
	"testing"
	"time"

	"pgregory.net/rapid"
)

func TestRecurringScheduleModel(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := rt.Context()
		path := filepath.Join(t.TempDir(), "schedule.sqlite")
		s := openModelService(rt, path)
		defer func() { check(rt, s.Close()) }()

		base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
		at := func(tick int) time.Time { return base.Add(time.Duration(tick) * time.Second) }
		tick := 0
		now := func() time.Time { return at(tick) }
		s.setTestClock(now)
		first := rapid.IntRange(1, 4).Draw(rt, "first slot")
		period := rapid.IntRange(1, 5).Draw(rt, "period")
		ttl := rapid.IntRange(1, 8).Draw(rt, "run lifetime")
		request := spec()
		request.Schedule = Schedule{Kind: ScheduleRecurring, At: at(first), Every: time.Duration(period) * time.Second}
		request.RunTimeout = time.Duration(ttl) * time.Second
		task, err := s.CreateTask(ctx, testOwner, "recurring", request)
		check(rt, err)

		type occurrence struct {
			slot, created int
			id            string // observed once, used only to address this occurrence
			canceled      bool
		}
		var history []occurrence
		for _, delay := range rapid.SliceOfN(rapid.IntRange(0, 12), 1, 16).Draw(rt, "poll gaps") {
			if len(history) > 0 && rapid.Bool().Draw(rt, "cancel a prior run") {
				r := &history[rapid.IntRange(0, len(history)-1).Draw(rt, "occurrence")]
				if tick < r.slot+ttl {
					_, err := s.CancelRun(ctx, testOwner, r.id)
					check(rt, err)
					r.canceled = true
				}
			}
			lastPoll := tick
			tick += delay
			if rapid.Bool().Draw(rt, "reopen before poll") {
				check(rt, s.Close())
				s = openModelService(rt, path)
				s.setTestClock(now)
			}
			check(rt, s.scheduleOccurrences(ctx, time.Time{}))
			check(rt, s.store.Reconcile(ctx, time.Time{}))

			// Enumerate the calendar seconds the scheduler missed. A poll
			// records only the latest matching slot, not every elapsed slot.
			latest := 0
			for sec := lastPoll + 1; sec <= tick; sec++ {
				if sec >= first && (sec-first)%period == 0 {
					latest = sec
				}
			}
			if latest != 0 {
				history = append(history, occurrence{slot: latest, created: tick})
			}
			runs, err := s.ListRuns(ctx, testOwner, task.ID)
			check(rt, err)
			if len(runs) != len(history) {
				rt.Fatalf("poll at %d: got %d occurrences, want %d", tick, len(runs), len(history))
			}
			for i, run := range runs {
				want := &history[i]
				if want.id == "" {
					want.id = run.ID
				}
				status := RunQueued
				if want.canceled {
					status = RunCanceled
				} else if tick >= want.slot+ttl {
					status = RunDeadlineExceeded
				}
				if run.ID == "" || run.ID != want.id || run.Status != status || !run.CreatedAt.Equal(at(want.created)) ||
					!run.ReadyAt.Equal(at(want.slot)) || !run.Deadline.Equal(at(want.slot+ttl)) {
					rt.Fatalf("poll at %d, occurrence %d: got %s, created %s, ready %s, deadline %s; want same Run, %s, ticks %d/%d/%d",
						tick, i, run.Status, run.CreatedAt, run.ReadyAt, run.Deadline, status, want.created, want.slot, want.slot+ttl)
				}
			}
		}
	})
}
