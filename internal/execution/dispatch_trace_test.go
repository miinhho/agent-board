package execution

import (
	"context"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Hold the empty snapshot until the submission commits. The exclusive worker
// can only read again if the submission left a pending cue.
type emptyDispatchWake struct {
	Store
	read  chan struct{}
	sleep <-chan struct{}
}

func (s *emptyDispatchWake) DiscoverDispatch(ctx context.Context, capacity int, canClaim bool, backoff WakeBackoff) (DispatchWake, error) {
	wake, err := s.Store.DiscoverDispatch(ctx, capacity, canClaim, backoff)
	if s.read != nil {
		close(s.read)
		s.read = nil
		select {
		case <-s.sleep:
		case <-ctx.Done():
		}
	}
	return wake, err
}

func blockedDispatchSpan(t *testing.T, name string) (trace.Tracer, <-chan struct{}, func()) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(traceExportFunc(func(span sdktrace.ReadOnlySpan) {
		if span.Name() == name {
			close(entered)
			<-release
		}
	})))
	t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
	return provider.Tracer("dispatch-observer"), entered, sync.OnceFunc(func() { close(release) })
}

func awaitDispatch[T any](t *testing.T, ctx context.Context, ch <-chan T, event string) T {
	t.Helper()
	select {
	case v := <-ch:
		check(t, ctx.Err())
		return v
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", event, ctx.Err())
		var zero T
		return zero
	}
}

func TestCommittedSubmissionWakesDispatcherBeforeOriginEnds(t *testing.T) {
	for _, mode := range []string{"create", "installed_create", "start"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			tracer, observing, release := blockedDispatchSpan(t, "execution.run.origin")
			defer release()
			started := make(chan AttemptInput, 1)
			runner := programFunc(func(_ context.Context, in AttemptInput) (Outcome, error) {
				started <- in
				return Outcome{}, nil
			})
			configure := func(cfg *Config) {
				cfg.Tracer, cfg.ExclusiveDispatch = tracer, true
				cfg.Runner = installedTestRunner{programFunc: runner}
			}
			var s *Service
			if mode == "installed_create" {
				store, err := OpenInstalledSQLite(ctx, filepath.Join(t.TempDir(), "installed.db"))
				check(t, err)
				t.Cleanup(func() { check(t, store.Close()) })
				var cfg Config
				configure(&cfg)
				var assignments *WorkloadAssignmentService
				s, assignments = installedServices(t, store, cfg, nil)
				t.Cleanup(func() {
					stop, stopCancel := context.WithTimeout(context.Background(), time.Second)
					defer stopCancel()
					check(t, s.Stop(stop))
				})
				setInstalledTestAssignment(t, assignments, "assign", "worker", 0)
			} else {
				s = testOpen(t, "", configure)
			}
			read, sleep := make(chan struct{}), make(chan struct{})
			s.store = &emptyDispatchWake{Store: s.store, read: read, sleep: sleep}
			submit := func() (string, error) {
				oneShot := spec()
				oneShot.Schedule = Schedule{Kind: ScheduleOnce, At: time.Now().UTC().Truncate(time.Microsecond)}
				task, err := s.CreateTask(ctx, testOwner, "once", oneShot)
				return task.InitialRunID, err
			}
			if mode == "start" {
				task := makeTask(t, s, "manual", spec())
				submit = func() (string, error) {
					run, err := s.StartRun(ctx, testOwner, task.ID, "manual", nil)
					return run.ID, err
				}
			}
			check(t, s.Start(ctx))
			awaitDispatch(t, ctx, read, "empty discovery snapshot")
			type submission struct {
				id  string
				err error
			}
			submitted := make(chan submission, 1)
			go func() {
				id, err := submit()
				submitted <- submission{id, err}
			}()
			awaitDispatch(t, ctx, observing, "origin span export")
			close(sleep)
			attempt := awaitDispatch(t, ctx, started, "committed Run while origin export is blocked")
			release()
			result := awaitDispatch(t, ctx, submitted, "submission result")
			check(t, result.err)
			if attempt.Run.ID != result.id {
				t.Fatalf("started Run %q, submitted %q", attempt.Run.ID, result.id)
			}
		})
	}
}

func TestCommittedParkFreesLocalSlotBeforeSpanEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	tracer, observing, release := blockedDispatchSpan(t, "execution.run.park")
	defer release()
	started := make(chan AttemptInput, 3)
	revoked, unwind, park := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(unwind)
	s := testOpen(t, "", func(cfg *Config) {
		cfg.MaxConcurrent, cfg.Tracer = 1, tracer
		cfg.Runner = programFunc(func(attempt context.Context, in AttemptInput) (Outcome, error) {
			started <- in
			switch string(in.Run.Input) {
			case "unwind":
				<-attempt.Done()
				close(revoked)
				<-unwind
			case "park":
				select {
				case <-park:
				case <-attempt.Done():
					return Outcome{}, attempt.Err()
				}
				if err := in.PrepareWait(attempt, "approval"); err != nil {
					return Outcome{}, err
				}
				return Outcome{Wait: &WaitRequest{Key: "approval"}}, nil
			}
			return Outcome{}, nil
		})
	})
	var now atomic.Int64
	now.Store(time.Now().UnixMicro())
	s.setTestClock(func() time.Time { return time.UnixMicro(now.Load()).UTC() })
	sp := signalSpec()
	sp.MaxFailures = 1
	task := makeTask(t, s, "task", sp)
	first := makeRun(t, s, task, "first", []byte("unwind"))
	check(t, s.Start(ctx))
	active := awaitDispatch(t, ctx, started, "first runner")
	if active.Run.ID != first.ID {
		t.Fatalf("started Run %q, want %q", active.Run.ID, first.ID)
	}
	second := makeRun(t, s, task, "second", []byte("park"))
	now.Store(active.Attempt.Deadline.UnixMicro())
	s.nudge()
	awaitDispatch(t, ctx, revoked, "first runner cancellation")
	if got := awaitDispatch(t, ctx, started, "parking runner"); got.Run.ID != second.ID {
		t.Fatalf("started Run %q, want %q", got.Run.ID, second.ID)
	}
	third := makeRun(t, s, task, "third", nil)
	close(park)
	awaitDispatch(t, ctx, observing, "park span export")
	if waiting := readRun(t, s, second.ID); waiting.Status != RunWaiting || waiting.WaitKey != "approval" {
		t.Fatalf("park export preceded commit: %+v", waiting)
	}
	if got := awaitDispatch(t, ctx, started, "queued runner while park export is blocked"); got.Run.ID != third.ID {
		t.Fatalf("started Run %q, want %q", got.Run.ID, third.ID)
	}
}
