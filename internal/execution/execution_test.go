package execution

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var testOwner = identity.Actor{Namespace: "primary", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
var testPublisher = identity.Principal{Kind: identity.Workload, SubjectID: "publisher"}

type programFunc func(context.Context, AttemptInput) (Outcome, error)

func (f programFunc) Run(ctx context.Context, in AttemptInput) (Outcome, error) { return f(ctx, in) }

func testOpen(t *testing.T, path string, options ...func(*Config)) *Service {
	t.Helper()
	if path == "" {
		path = filepath.Join(t.TempDir(), "execution.sqlite")
	}
	cfg := Config{PollInterval: 10 * time.Millisecond, Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) {
		return Outcome{}, nil
	})}
	for _, option := range options {
		option(&cfg)
	}
	s, err := openServiceForTest(t.Context(), path, cfg)
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		check(t, s.Stop(ctx))
		check(t, s.Close())
	})
	return s
}

type testFataler interface {
	Helper()
	Fatal(...any)
	Fatalf(string, ...any)
}

func check(t testFataler, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantError(t testFataler, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v; want %v", got, want)
	}
}

func spec() TaskSpec {
	return TaskSpec{WorkspaceID: "workspace", Argv: []string{"program", "argument"}, RunTimeout: time.Minute, AttemptTimeout: 10 * time.Second, MaxFailures: 3}
}

func TestCreateTaskRejectsInvalidArgvBeforeReservation(t *testing.T) {
	s := testOpen(t, "")
	taskSpec := spec()
	for _, argv := range [][]string{{"bad\x00program"}, {"program", "bad\x00arg"}, {"program", "\xff"}} {
		taskSpec.Argv = argv
		_, err := s.CreateTask(t.Context(), testOwner, "operation", taskSpec)
		wantError(t, err, ErrInvalid)
	}
	taskSpec.Argv = []string{"program", "", "한글"}
	task := makeTask(t, s, "operation", taskSpec)
	stored, err := s.GetTask(t.Context(), testOwner, task.ID)
	check(t, err)
	if !reflect.DeepEqual(stored.Spec.Argv, taskSpec.Argv) {
		t.Fatalf("stored arguments = %q; want %q", stored.Spec.Argv, taskSpec.Argv)
	}
}

func signalSpec() TaskSpec {
	s := spec()
	s.SignalSubscriptionID, s.SignalPublisher = "subscription", testPublisher
	return s
}

func (s *Service) acceptSignal(ctx context.Context, task Task, delivery Delivery, signal Signal) (string, error) {
	accepted, err := s.persistSignal(ctx, task, delivery, signal)
	s.observeSignal(accepted, err)
	if err != nil {
		return "", err
	}
	return accepted.RunID, nil
}

func (s *Service) finishProgram(ctx context.Context, in AttemptInput, outcome Outcome, runErr error) error {
	_, err := s.store.CompleteAttempt(ctx, in, outcome, runErr)
	return err
}

func makeTask(t *testing.T, s *Service, key string, spec TaskSpec) Task {
	t.Helper()
	task, err := s.CreateTask(t.Context(), testOwner, key, spec)
	check(t, err)
	return task
}

func makeRun(t *testing.T, s *Service, task Task, key string, input []byte) Run {
	t.Helper()
	r, err := s.StartRun(t.Context(), task.Owner, task.ID, key, input)
	check(t, err)
	return r
}

func readRun(t *testing.T, s *Service, id string) Run {
	t.Helper()
	r, err := s.GetRun(t.Context(), testOwner, id)
	check(t, err)
	return r
}

func fixedClock(s *Service) *time.Time {
	now := ClockTime(time.Now())
	s.setTestClock(func() time.Time { return now })
	return &now
}

func claimRun(t *testing.T, s *Service, runID string) AttemptInput {
	t.Helper()
	in, err := s.claim(t.Context(), time.Time{})
	check(t, err)
	if in.Run.ID != runID || in.Attempt.ID == "" {
		t.Fatalf("claim = %+v; want Run %q", in, runID)
	}
	return in.AttemptInput
}

func event(task Task, id string) Delivery {
	return Delivery{Lease: Lease{Namespace: task.Owner.Namespace, SubscriptionID: task.Spec.SignalSubscriptionID, DeliveryID: "delivery-" + id, Token: "token-" + id},
		MessageID: id, Publisher: task.Spec.SignalPublisher}
}

func eventually(t *testing.T, description string, predicate func() bool) {
	t.Helper()
	eventuallyWithin(t, 3*time.Second, description, predicate)
}

func eventuallyWithin(t *testing.T, timeout time.Duration, description string, predicate func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if predicate() {
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", description)
		}
	}
}

func TestOnceAndRecurringSurviveReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schedules.sqlite")
	s := testOpen(t, path)
	now := fixedClock(s)
	base := *now
	once := spec()
	once.Schedule = Schedule{Kind: ScheduleOnce, At: base.Add(5 * time.Second)}
	onceTask := makeTask(t, s, "once", once)
	initial := readRun(t, s, onceTask.InitialRunID)
	if !initial.ReadyAt.Equal(once.Schedule.At) || !initial.Deadline.Equal(once.Schedule.At.Add(once.RunTimeout)) {
		t.Fatalf("incorrect one-shot times: %+v", initial)
	}
	periodic := spec()
	periodic.Schedule = Schedule{Kind: ScheduleRecurring, At: base.Add(2 * time.Second), Every: 2 * time.Second}
	periodicTask := makeTask(t, s, "periodic", periodic)
	check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	before, err := s.ListRuns(t.Context(), testOwner, periodicTask.ID)
	check(t, err)
	if len(before) != 0 {
		t.Fatalf("recurrence fired early: %+v", before)
	}
	*now = base.Add(2 * time.Second)
	for range 2 {
		check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	}
	check(t, s.Close())

	s = testOpen(t, path)
	now = fixedClock(s)
	for _, offset := range []time.Duration{7, 7, 8, 8} {
		*now = base.Add(offset * time.Second)
		check(t, s.scheduleOccurrences(t.Context(), time.Time{}))
	}
	runs, err := s.ListRuns(t.Context(), testOwner, periodicTask.ID)
	check(t, err)
	var got []time.Time
	for _, r := range runs {
		got = append(got, r.ReadyAt)
	}
	want := []time.Time{base.Add(2 * time.Second), base.Add(6 * time.Second), base.Add(8 * time.Second)}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("recurring occurrences = %v; want %v", got, want)
	}
	if duplicate := makeTask(t, s, "once", once); duplicate.ID != onceTask.ID || duplicate.InitialRunID != initial.ID {
		t.Fatalf("one-shot replay created a different Run: %+v", duplicate)
	}
}

func TestPreparedWaitCheckpointAndStaleResults(t *testing.T) {
	path := filepath.Join(t.TempDir(), "early-signal.sqlite")
	s := testOpen(t, path)
	fixedClock(s)
	const key = "first"
	task := makeTask(t, s, "wait", signalSpec())
	r := makeRun(t, s, task, "manual", []byte("input"))
	a := claimRun(t, s, r.ID)
	stale := event(task, "unprepared")
	_, err := s.acceptSignal(t.Context(), task, stale, Signal{RunID: r.ID, WaitKey: "first", Payload: []byte("unprepared")})
	wantError(t, err, ErrInvalidSignal)
	check(t, s.CheckpointAttempt(t.Context(), testOwner, r.ID, a.Attempt.ID, []byte(key)))
	check(t, s.PrepareWait(t.Context(), testOwner, r.ID, a.Attempt.ID, key))
	wake := Signal{RunID: r.ID, WaitKey: "first", Payload: []byte("first payload")}
	accepted, err := s.acceptSignal(t.Context(), task, event(task, "early"), wake)
	check(t, err)
	if accepted != r.ID || readRun(t, s, r.ID).Status != RunRunning {
		t.Fatal("early wake did not commit before parking")
	}
	check(t, s.Close())
	s = testOpen(t, path)
	now := fixedClock(s)
	*now = a.Attempt.Deadline
	check(t, s.store.Reconcile(t.Context(), time.Time{}))
	replacement := claimRun(t, s, r.ID)
	if replacement.Attempt.Number != 2 || replacement.Run.Failures != 1 || string(replacement.Run.Checkpoint) != key || len(replacement.Run.Signal) != 0 {
		t.Fatalf("incorrect replacement before parking: %+v", replacement)
	}
	wantError(t, s.ParkAttempt(t.Context(), testOwner, r.ID, replacement.Attempt.ID, key), ErrConflict)
	check(t, s.PrepareWait(t.Context(), testOwner, r.ID, replacement.Attempt.ID, key))
	check(t, s.PrepareWait(t.Context(), testOwner, r.ID, replacement.Attempt.ID, key))
	wantError(t, s.PrepareWait(t.Context(), testOwner, r.ID, a.Attempt.ID, key), ErrStaleAttempt)
	wantError(t, s.ParkAttempt(t.Context(), testOwner, r.ID, a.Attempt.ID, key), ErrStaleAttempt)
	changed := wake
	changed.Payload = []byte("different payload under the same message ID")
	_, err = s.acceptSignal(t.Context(), task, event(task, "early"), changed)
	wantError(t, err, ErrInvalidSignal)
	_, err = s.acceptSignal(t.Context(), task, event(task, "different-early-message"), changed)
	check(t, err)
	check(t, s.ParkAttempt(t.Context(), testOwner, r.ID, replacement.Attempt.ID, key))
	b := claimRun(t, s, r.ID)
	check(t, s.ParkAttempt(t.Context(), testOwner, r.ID, replacement.Attempt.ID, key))
	if b.Attempt.ID == replacement.Attempt.ID || b.Attempt.Number != 3 || string(b.Run.Checkpoint) != key || string(b.Run.Signal) != "first payload" || string(b.Run.Input) != "input" || b.Run.Owner != testOwner || b.Run.Failures != 1 {
		t.Fatalf("incorrect resumed attempt: %+v", b)
	}
	wantError(t, s.finishProgram(t.Context(), a, Outcome{}, nil), ErrStaleAttempt)
	wantError(t, s.CheckpointAttempt(t.Context(), testOwner, r.ID, a.Attempt.ID, []byte("stale")), ErrStaleAttempt)
	wantError(t, s.PrepareWait(t.Context(), testOwner, r.ID, a.Attempt.ID, "second"), ErrStaleAttempt)
	wantError(t, s.PrepareWait(t.Context(), testOwner, r.ID, b.Attempt.ID, "first"), ErrConflict)
	check(t, s.PrepareWait(t.Context(), testOwner, r.ID, b.Attempt.ID, "second"))
	check(t, s.ParkAttempt(t.Context(), testOwner, r.ID, b.Attempt.ID, "second"))
	check(t, s.Close())
	s = testOpen(t, path)
	*fixedClock(s) = *now
	_, err = s.acceptSignal(t.Context(), task, event(task, "late"), wake)
	wantError(t, err, ErrInvalidSignal)
	replay, err := s.acceptSignal(t.Context(), task, event(task, "early"), wake)
	check(t, err)
	if replay != r.ID {
		t.Fatalf("receipt replay returned %q instead of %q", replay, r.ID)
	}
	if got := readRun(t, s, r.ID); got.Status != RunWaiting || got.WaitKey != "second" || len(got.Signal) != 0 {
		t.Fatalf("late first signal changed second wait: %+v", got)
	}
	wake.WaitKey, wake.Payload = "second", []byte("second payload")
	_, err = s.acceptSignal(t.Context(), task, event(task, "new"), wake)
	check(t, err)
	c := claimRun(t, s, r.ID)
	if string(c.Run.Signal) != "second payload" || !c.Run.Deadline.Equal(r.Deadline) {
		t.Fatalf("second wake = %+v", c.Run)
	}
	check(t, s.finishProgram(t.Context(), c, Outcome{Checkpoint: []byte("complete")}, nil))
	if got := readRun(t, s, r.ID); got.Status != RunSucceeded || string(got.Checkpoint) != "complete" || got.ExitCode == nil || *got.ExitCode != 0 {
		t.Fatalf("final Run = %+v", got)
	}
}

func TestOwnerAndPublisherScopes(t *testing.T) {
	s := testOpen(t, "")
	guesser := identity.Actor{Namespace: testOwner.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "other"}}
	guessed, err := s.CreateTask(t.Context(), guesser, "owner", signalSpec())
	check(t, err)
	task := makeTask(t, s, "owner", signalSpec())
	if guessed.ID == task.ID || task.Owner != testOwner {
		t.Fatalf("another user's reservation captured the owner's task: %+v", task)
	}
	r := makeRun(t, s, task, "once", []byte("original"))
	in := claimRun(t, s, r.ID)
	for _, outsider := range []identity.Actor{
		guesser,
		{Namespace: "other", Principal: identity.Principal{Kind: identity.User, SubjectID: testOwner.SubjectID}},
		{Namespace: testOwner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: testOwner.SubjectID}},
	} {
		want := ErrNotFound
		if outsider.Kind == identity.Workload {
			want = ErrUnauthorized
		}
		_, err := s.GetTask(t.Context(), outsider, task.ID)
		wantError(t, err, want)
		_, err = s.GetRun(t.Context(), outsider, r.ID)
		wantError(t, err, want)
		_, err = s.ListRuns(t.Context(), outsider, task.ID)
		wantError(t, err, want)
		_, err = s.ListAttempts(t.Context(), outsider, r.ID)
		wantError(t, err, want)
		_, err = s.StartRun(t.Context(), outsider, task.ID, "start", nil)
		wantError(t, err, want)
		_, err = s.CancelRun(t.Context(), outsider, r.ID)
		wantError(t, err, want)
		wantError(t, s.PrepareWait(t.Context(), outsider, r.ID, in.Attempt.ID, "wait"), want)
		wantError(t, s.ParkAttempt(t.Context(), outsider, r.ID, in.Attempt.ID, "wait"), want)
		wantError(t, s.CheckpointAttempt(t.Context(), outsider, r.ID, in.Attempt.ID, nil), want)
	}
	other := spec()
	other.Argv = []string{"changed"}
	_, err = s.CreateTask(t.Context(), testOwner, "owner", other)
	wantError(t, err, ErrConflict)
	_, err = s.CreateTask(t.Context(), testOwner, "another-task", signalSpec())
	wantError(t, err, ErrConflict)
	_, err = s.StartRun(t.Context(), testOwner, task.ID, "once", []byte("different"))
	wantError(t, err, ErrConflict)
	check(t, s.PrepareWait(t.Context(), testOwner, r.ID, in.Attempt.ID, "valid"))
	wake := Signal{RunID: r.ID, WaitKey: "valid", Payload: []byte("authorized")}
	for _, publisher := range []identity.Principal{
		{Kind: identity.User, SubjectID: testPublisher.SubjectID},
		{Kind: identity.Workload, SubjectID: "someone else"},
	} {
		bad := event(task, "wrong-publisher")
		bad.Publisher = publisher
		_, err := s.acceptSignal(t.Context(), task, bad, wake)
		wantError(t, err, ErrInvalidSignal)
	}
	foreign := event(task, "wrong-namespace")
	foreign.Namespace = "outside"
	_, err = s.acceptSignal(t.Context(), task, foreign, wake)
	wantError(t, err, ErrInvalidSignal)
	bad := event(task, "wrong-subscription")
	bad.SubscriptionID = "another"
	_, err = s.acceptSignal(t.Context(), task, bad, wake)
	wantError(t, err, ErrInvalidSignal)
	otherTask := makeTask(t, s, "wrong-task", other)
	otherRun := makeRun(t, s, otherTask, "same-key", nil)
	wrong := wake
	wrong.RunID = otherRun.ID
	_, err = s.acceptSignal(t.Context(), task, event(task, "cross-task"), wrong)
	wantError(t, err, ErrInvalidSignal)
	if r2 := makeRun(t, s, task, "once", []byte("original")); r2.ID != r.ID || !reflect.DeepEqual(r2.Input, r.Input) {
		t.Fatalf("manual key replay = %+v; want %q", r2, r.ID)
	}
}

func TestExecutionWakeUsesStoreClock(t *testing.T) {
	s := testOpen(t, "")
	now := time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC)
	s.setTestClock(func() time.Time { return now })
	request := spec()
	request.Schedule = Schedule{Kind: ScheduleOnce, At: now.Add(time.Minute)}
	makeTask(t, s, "future-clock", request)
	observed := time.Now()
	wake, err := s.store.DiscoverDispatch(t.Context(), s.config.MaxConcurrent, true, WakeBackoff{})
	check(t, err)
	if delay := wake.localTimer(observed).Sub(observed); delay != time.Minute {
		t.Fatalf("wake delay with skewed store clock = %s, want 1m", delay)
	}
}
