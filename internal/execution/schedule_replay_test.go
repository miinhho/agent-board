package execution

import (
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestLegacyScheduleReservationReplay(t *testing.T) {
	for _, tc := range []struct {
		name     string
		schedule Schedule
		timeout  time.Duration
		raw      string
	}{
		{
			"fractional interval", Schedule{Kind: ScheduleRecurring, At: time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC), Every: 1500 * time.Nanosecond}, time.Minute,
			`{"WorkspaceID":"workspace","Argv":["program"],"Schedule":{"Kind":"recurring","At":"2030-01-07T09:00:00Z","Every":1500},"SignalSubscriptionID":"","SignalPublisher":{"TenantID":"","SubjectID":"","Kind":""},"RunTimeout":60000000000,"AttemptTimeout":60000000000,"RetryDelay":0,"MaxFailures":3}`,
		},
		{
			"overflow deadline", Schedule{Kind: ScheduleOnce, At: time.Date(9999, 12, 31, 23, 59, 59, 999998000, time.UTC)}, 2 * time.Microsecond,
			`{"WorkspaceID":"workspace","Argv":["program"],"Schedule":{"Kind":"once","At":"9999-12-31T23:59:59.999998Z","Every":0},"SignalSubscriptionID":"","SignalPublisher":{"TenantID":"","SubjectID":"","Kind":""},"RunTimeout":2000,"AttemptTimeout":2000,"RetryDelay":0,"MaxFailures":3}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.sqlite")
			s := testOpen(t, path)
			request := TaskSpec{WorkspaceID: "workspace", Argv: []string{"program"}, Schedule: tc.schedule, RunTimeout: tc.timeout}
			valid := request
			if tc.schedule.Kind == ScheduleRecurring {
				valid.Schedule.Every = time.Microsecond
			} else {
				valid.RunTimeout = time.Microsecond
			}
			// Keep the real reservation, Run and River job; restore the bytes and deadline stored before the bounds check.
			original := makeTask(t, s, "original", valid)
			_, err := s.db.ExecContext(t.Context(), `UPDATE execution_tasks SET spec = ? WHERE id = ?`, []byte(tc.raw), original.ID)
			check(t, err)
			deadline := tc.schedule.At.Add(tc.timeout)
			if tc.schedule.Kind == ScheduleOnce {
				_, err = s.db.ExecContext(t.Context(), `UPDATE execution_runs SET deadline = ? WHERE id = ?`, deadline.UnixMicro(), original.InitialRunID)
				check(t, err)
			}
			check(t, s.Close())
			s = testOpen(t, path)

			stored, err := s.GetTask(t.Context(), testOwner, original.ID)
			check(t, err)
			if got := makeTask(t, s, "original", request); !reflect.DeepEqual(got, stored) {
				t.Fatalf("replay returned %+v, want stored task %+v", got, stored)
			}
			if tc.schedule.Kind == ScheduleOnce {
				runs, err := s.ListRuns(t.Context(), testOwner, original.ID)
				check(t, err)
				if len(runs) != 1 || runs[0].ID != original.InitialRunID || !runs[0].Deadline.Equal(deadline) {
					t.Fatalf("replay changed the historical Run: %+v", runs)
				}
			}
			other := testOwner
			other.SubjectID = "other-owner"
			_, err = s.CreateTask(t.Context(), other, "original", request)
			wantError(t, err, ErrInvalid)
			other = testOwner
			other.TenantID = "other-tenant"
			_, err = s.CreateTask(t.Context(), other, "original", request)
			wantError(t, err, ErrInvalid)
			changed := request
			changed.WorkspaceID = "other-workspace"
			_, err = s.CreateTask(t.Context(), testOwner, "original", changed)
			wantError(t, err, ErrConflict)
			_, err = s.CreateTask(t.Context(), testOwner, "fresh", request)
			wantError(t, err, ErrInvalid)

			check(t, s.Close())
			s = testOpen(t, path)
			if corrected := makeTask(t, s, "fresh", valid); corrected.ID == original.ID || corrected.Spec.Schedule != valid.Schedule || corrected.Spec.RunTimeout != valid.RunTimeout {
				t.Fatalf("corrected request did not get its own reservation: %+v", corrected)
			}
		})
	}
}
