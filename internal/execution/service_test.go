package execution

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/riverqueue/river/rivertype"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type queuedInbox <-chan Delivery

func (q queuedInbox) Claim(_ context.Context, subscription string) (Delivery, bool, error) {
	select {
	case d := <-q:
		if d.SubscriptionID != subscription {
			return Delivery{}, false, fmt.Errorf("claimed %q instead of %q", subscription, d.SubscriptionID)
		}
		return d, true, nil
	default:
		return Delivery{}, false, nil
	}
}

func (queuedInbox) Ack(context.Context, Lease) error { return nil }

func (queuedInbox) Reject(_ context.Context, _ Lease, reason string) error {
	return fmt.Errorf("unexpected rejection: %s", reason)
}

func TestInboxPollerRoutesSameSubscriptionByOwner(t *testing.T) {
	other := testOwner
	other.SubjectID = "other"
	first, second := make(chan Delivery, 1), make(chan Delivery, 1)
	bindings := map[identity.Principal]Inbox{testOwner: queuedInbox(first), other: queuedInbox(second)}
	s := testOpen(t, "", func(cfg *Config) {
		cfg.InboxFor = func(owner identity.Principal) Inbox { return bindings[owner] }
		cfg.DecodeSignal = decodeEvent
	})
	spec := signalSpec()
	spec.Schedule.Kind = ScheduleEvent
	taskA, err := s.CreateTask(t.Context(), testOwner, "owner-event", spec)
	check(t, err)
	taskB, err := s.CreateTask(t.Context(), other, "owner-event", spec)
	check(t, err)
	for _, item := range []struct {
		task Task
		in   chan<- Delivery
	}{{taskA, first}, {taskB, second}} {
		d := event(item.task, "same-id-across-owners")
		d.Payload = []byte(item.task.Owner.SubjectID)
		item.in <- d
	}
	check(t, s.Start(t.Context()))
	for _, task := range []Task{taskA, taskB} {
		eventually(t, "event Run for "+task.Owner.SubjectID, func() bool {
			runs, err := s.ListRuns(t.Context(), task.Owner, task.ID)
			check(t, err)
			if len(runs) == 0 {
				return false
			}
			if len(runs) != 1 || runs[0].Owner != task.Owner || string(runs[0].Input) != task.Owner.SubjectID {
				t.Fatalf("owner %q received the wrong Run: %+v", task.Owner.SubjectID, runs)
			}
			return runs[0].Status == RunSucceeded
		})
	}
}

func TestRunnerOutcomeParksWithCheckpointAndResumes(t *testing.T) {
	const key = "approval"
	inbox := make(chan Delivery, 1)
	resumed := make(chan AttemptInput, 1)
	var runID string
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
	s := testOpen(t, "", func(cfg *Config) {
		cfg.Tracer = provider.Tracer("test-runner-outcome")
		cfg.InboxFor = func(identity.Principal) Inbox { return queuedInbox(inbox) }
		cfg.DecodeSignal = func(d Delivery) (Signal, error) {
			return Signal{RunID: runID, WaitKey: key, Payload: d.Payload}, nil
		}
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			if in.Attempt.Number == 1 {
				if err := in.PrepareWait(ctx, key); err != nil {
					return Outcome{}, err
				}
				return Outcome{Wait: &WaitRequest{Key: key}, Checkpoint: []byte("before park")}, nil
			}
			resumed <- in
			return Outcome{}, nil
		})
	})
	task := makeTask(t, s, "task", signalSpec())
	run := makeRun(t, s, task, "run", nil)
	runID = run.ID
	check(t, s.Start(t.Context()))
	eventually(t, "runner outcome to park the Run", func() bool {
		view := readRun(t, s, runID)
		if !view.FinishedAt.IsZero() {
			t.Fatalf("runner outcome finished the Run instead of parking it: %+v", view)
		}
		if view.Status != RunWaiting {
			return false
		}
		if view.WaitKey != key || string(view.Checkpoint) != "before park" || view.ActiveAttemptID != "" {
			t.Fatalf("parked Run lacks the committed checkpoint or wait: %+v", view)
		}
		return true
	})
	delivery := event(task, "approval-message")
	delivery.Payload = []byte("approved")
	inbox <- delivery
	next := awaitAttempt(t, resumed)
	if next.Run.ID != runID || next.Attempt.Number != 2 || string(next.Run.Checkpoint) != "before park" || string(next.Run.Signal) != "approved" {
		t.Fatalf("resumed attempt did not receive the parked state: %+v", next)
	}
	eventually(t, "resumed program success", func() bool { return readRun(t, s, runID).Status == RunSucceeded })
	attempts, err := s.ListAttempts(t.Context(), testOwner, runID)
	check(t, err)
	if len(attempts) != 2 || attempts[0].Status != AttemptWaiting || attempts[1].Status != AttemptSucceeded {
		t.Fatalf("park/resume history = %+v", attempts)
	}
	eventually(t, "park span for runner wait outcome", func() bool {
		spans := recorder.Ended()
		for _, span := range spans {
			if span.Name() == "execution.run.park" {
				origin, parent := spans[0].SpanContext(), span.Parent()
				if parent.TraceID() != origin.TraceID() || parent.SpanID() != origin.SpanID() {
					t.Fatal("runner wait outcome did not trace to its Run origin")
				}
				return true
			}
		}
		return false
	})
}

func TestUnpreparedRunnerWaitCountsAsAttemptFailure(t *testing.T) {
	s := testOpen(t, "", func(cfg *Config) {
		cfg.Runner = programFunc(func(context.Context, AttemptInput) (Outcome, error) {
			return Outcome{Wait: &WaitRequest{Key: "unprepared"}}, nil
		})
	})
	task := makeTask(t, s, "task", signalSpec())
	run := makeRun(t, s, task, "run", nil)
	check(t, s.Start(t.Context()))
	eventually(t, "invalid park to fail the Run", func() bool { return readRun(t, s, run.ID).Status == RunFailed })
	got := readRun(t, s, run.ID)
	attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
	check(t, err)
	if got.Failures != 1 || len(attempts) != 1 || attempts[0].Status != AttemptFailed {
		t.Fatalf("invalid park should be terminal and count one failed attempt: Run %+v; attempts %+v", got, attempts)
	}
}

func TestExpiredLeasesAndUnwindingCallLimit(t *testing.T) {
	started := make(chan AttemptInput, 3)
	canceled := make(chan string, 2)
	firstRelease, secondRelease := make(chan struct{}, 1), make(chan struct{}, 1)
	unwind := map[string]<-chan struct{}{"first": firstRelease, "second": secondRelease}
	s := testOpen(t, "", func(cfg *Config) {
		cfg.MaxConcurrent = 1
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			started <- in
			if release := unwind[string(in.Run.Input)]; release != nil {
				<-ctx.Done()
				canceled <- in.Run.ID
				<-release
			}
			return Outcome{}, nil
		})
	})
	t.Cleanup(func() {
		close(firstRelease)
		close(secondRelease)
	})
	var now atomic.Int64
	now.Store(time.Now().UnixMicro())
	s.now = func() time.Time { return time.UnixMicro(now.Load()).UTC() }
	spec := spec()
	spec.MaxFailures = 1
	task := makeTask(t, s, "task", spec)
	first := makeRun(t, s, task, "first", []byte("first"))
	check(t, s.Start(t.Context()))
	active := awaitAttempt(t, started)
	if active.Run.ID != first.ID {
		t.Fatalf("wrong first attempt: %+v", active.Attempt)
	}
	expire := func(in AttemptInput) {
		now.Store(in.Attempt.Deadline.UnixMicro())
		s.nudge()
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		select {
		case id := <-canceled:
			if id != in.Run.ID {
				t.Fatalf("expected cancellation of %q, got %q", in.Run.ID, id)
			}
		case <-ctx.Done():
			t.Fatalf("expired call for Run %q did not observe cancellation", in.Run.ID)
		}
	}
	second := makeRun(t, s, task, "second", []byte("second"))
	expire(active)
	next := awaitAttempt(t, started)
	if next.Run.ID != second.ID {
		t.Fatalf("expected the second Run to claim freed capacity: %+v", next)
	}
	third := makeRun(t, s, task, "third", nil)
	var latest int64
	for _, job := range dispatchJobs(t, s) {
		latest = max(latest, job.ID)
	}
	waitForJob(t, s, latest, rivertype.JobStateCompleted)
	expire(next)

	// Two deadline-only transitions bracket a complete scheduler pass with both calls held.
	for i := range 2 {
		short := spec
		short.RunTimeout = time.Millisecond
		short.Schedule = Schedule{Kind: ScheduleOnce, At: s.now()}
		marker := makeTask(t, s, fmt.Sprintf("marker-%d", i), short)
		now.Add((2 * time.Millisecond).Microseconds())
		s.nudge()
		eventually(t, "deadline maintenance at the invocation limit", func() bool {
			return readRun(t, s, marker.InitialRunID).Status == RunDeadlineExceeded
		})
	}
	if waiting := readRun(t, s, third.ID); waiting.Status != RunQueued || waiting.AttemptCount != 0 {
		t.Fatalf("third Run exceeded the local invocation limit: %+v", waiting)
	}

	firstRelease <- struct{}{}
	resumed := awaitAttempt(t, started)
	if resumed.Run.ID != third.ID {
		t.Fatalf("one completed call should allow the third Run to start: %+v", resumed)
	}
	eventually(t, "third Run success", func() bool { return readRun(t, s, third.ID).Status == RunSucceeded })
	for _, old := range []Run{first, second} {
		attempts, err := s.ListAttempts(t.Context(), testOwner, old.ID)
		check(t, err)
		if len(attempts) != 1 || attempts[0].Status != AttemptExpired || readRun(t, s, old.ID).Status != RunFailed {
			t.Fatalf("expired Run was not fenced: %+v", attempts)
		}
	}
}
