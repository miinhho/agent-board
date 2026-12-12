package execution

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// The first read observes an empty queue. Hold it until the submission commits;
// suppress later timer discoveries so only a pending cue can start the Run.
type emptyDispatchWake struct {
	Store
	read  chan struct{}
	sleep <-chan struct{}
}

func (s *emptyDispatchWake) NextWake(ctx context.Context, _ int, _ bool, _ WakeBackoff) (time.Time, time.Time, error) {
	if s.read != nil {
		close(s.read)
		s.read = nil
		select {
		case <-s.sleep:
		case <-ctx.Done():
		}
	}
	return time.Time{}, time.Time{}, ctx.Err()
}

func blockedDispatchSpan(t *testing.T, ctx context.Context, name string) (trace.Tracer, <-chan struct{}, chan<- struct{}) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(traceExportFunc(func(span sdktrace.ReadOnlySpan) {
		if span.Name() == name {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	})))
	t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
	return provider.Tracer("dispatch-observer"), entered, release
}

func awaitDispatch[T any](t *testing.T, ctx context.Context, ch <-chan T, event string) T {
	t.Helper()
	select {
	case v := <-ch:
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
			tracer, observing, release := blockedDispatchSpan(t, ctx, "execution.run.origin")
			started := make(chan AttemptInput, 1)
			runner := programFunc(func(_ context.Context, in AttemptInput) (Outcome, error) {
				started <- in
				return Outcome{}, nil
			})
			configure := func(cfg *Config) {
				cfg.Tracer, cfg.PollInterval = tracer, time.Hour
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
			close(release)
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
	tracer, observing, release := blockedDispatchSpan(t, ctx, "execution.run.park")
	started := make(chan AttemptInput, 3)
	revoked, unwind, park := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s := testOpen(t, "", func(cfg *Config) {
		cfg.MaxConcurrent, cfg.Tracer = 1, tracer
		cfg.Runner = programFunc(func(attempt context.Context, in AttemptInput) (Outcome, error) {
			started <- in
			switch string(in.Run.Input) {
			case "unwind":
				<-attempt.Done()
				close(revoked)
				select {
				case <-unwind:
				case <-ctx.Done():
				}
			case "park":
				select {
				case <-park:
				case <-ctx.Done():
					return Outcome{}, ctx.Err()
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
	close(release)
	close(unwind)
}
