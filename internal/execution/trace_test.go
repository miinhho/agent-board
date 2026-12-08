package execution

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// traced.sqlite.gz was created by the River-backed foundation at 754a18f0
// with a caller-traced manual Run and an hourly cron Task due at :15.
func TestUpgradeRiverDeploymentPreservesTraceAndCron(t *testing.T) {
	ctx := t.Context()
	tracer := sdktrace.NewTracerProvider()
	t.Cleanup(func() { check(t, tracer.Shutdown(context.Background())) })
	path := restoreRiverFixture(t, "traced")
	s := testOpen(t, path, func(cfg *Config) { cfg.Tracer = tracer.Tracer("upgrade") })
	now := fixedClock(s)
	*now = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	in, err := s.store.Claim(ctx, 1, false)
	check(t, err)
	parent := trace.SpanContextFromContext(s.runTraceParent(ctx, in.TraceContext))
	if string(in.Run.Input) != "existing input" || !parent.IsRemote() ||
		parent.TraceID().String() != "0123456789abcdef0123456789abcdef" || parent.TraceState().String() != "vendor=before-cutover" {
		t.Fatalf("migrated claim lost its input or origin: Run %q, parent %v", in.Run.ID, parent)
	}
	check(t, s.finishProgram(ctx, in.AttemptInput, Outcome{}, nil))

	base := *now
	*now = base.Add(75 * time.Minute)
	spec := spec()
	spec.Schedule = Schedule{Kind: ScheduleRecurring, Cron: "15 * * * *"}
	task := makeTask(t, s, "calendar", spec)
	if !task.CreatedAt.Equal(base) {
		t.Fatal("replay reserved a new cron task")
	}
	check(t, s.scheduleOccurrences(ctx))
	check(t, s.scheduleOccurrences(ctx))
	runs, err := s.ListRuns(ctx, testOwner, task.ID)
	check(t, err)
	if len(runs) != 1 || runs[0].Status != RunQueued || !runs[0].ReadyAt.Equal(*now) {
		t.Fatalf("migrated cron did not coalesce to its latest scheduled slot: %+v", runs)
	}
}

func TestRunTraceSurvivesQueueAndRetryReopen(t *testing.T) {
	const state = "vendor=caller"
	path := filepath.Join(t.TempDir(), "trace.sqlite")
	caller := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{
		"traceparent": "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
		"tracestate":  state,
	})
	bag, err := baggage.Parse("admission=private")
	check(t, err)
	caller = baggage.ContextWithBaggage(caller, bag)
	originRecorder := tracetest.NewSpanRecorder()
	originProvider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(originRecorder))
	created := testOpen(t, path, func(cfg *Config) { cfg.Tracer = originProvider.Tracer("origin") })
	base := *fixedClock(created)
	spec := spec()
	spec.RunTimeout, spec.RetryDelay = 5*time.Minute, time.Minute
	task := makeTask(t, created, "task", spec)
	run, err := created.StartRun(caller, testOwner, task.ID, "run", nil)
	check(t, err)
	check(t, created.Close())
	check(t, originProvider.Shutdown(t.Context()))

	spans := originRecorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "execution.run.origin" {
		t.Fatalf("expected the Run origin span, got %v", spans)
	}
	origin := spans[0].SpanContext()
	if callerSpan := trace.SpanContextFromContext(caller); !spans[0].Parent().Equal(callerSpan) || origin.TraceID() != callerSpan.TraceID() {
		t.Fatalf("Run origin %v does not continue caller %v", origin, callerSpan)
	}

	var first trace.SpanID
	for number := 1; number <= 2; number++ {
		recorder := tracetest.NewSpanRecorder()
		provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
		tracer := provider.Tracer("attempt")
		s := testOpen(t, path, func(cfg *Config) {
			cfg.Tracer = tracer
			cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
				if in.Run.ID != run.ID || in.Attempt.Number != number {
					t.Errorf("unexpected claimed Run or attempt: %+v", in)
				}
				if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(in.Attempt.Deadline) || baggage.FromContext(ctx).Len() != 0 {
					t.Errorf("runner did not keep the attempt deadline or received admission baggage")
				}
				_, span := tracer.Start(ctx, "attempt")
				span.End()
				if number == 1 {
					return Outcome{ExitCode: 1}, nil
				}
				return Outcome{}, nil
			})
		})
		*fixedClock(s) = base.Add(time.Duration(number-1) * spec.RetryDelay)
		startup, stale := tracer.Start(t.Context(), "startup")
		replay, err := s.StartRun(startup, testOwner, task.ID, "run", nil)
		check(t, err)
		if replay.ID != run.ID {
			t.Fatalf("replay returned Run %q, want %q", replay.ID, run.ID)
		}
		check(t, s.Start(startup))
		if number == 1 {
			eventually(t, "persisted queued retry", func() bool {
				r := readRun(t, s, run.ID)
				return r.Status == RunQueued && r.Failures == 1
			})
		} else {
			eventually(t, "Run success after reopening retry", func() bool { return readRun(t, s, run.ID).Status == RunSucceeded })
			attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
			check(t, err)
			if len(attempts) != 2 || attempts[0].Status != AttemptFailed || attempts[1].Status != AttemptSucceeded {
				t.Fatalf("unexpected retry history: %+v", attempts)
			}
		}
		check(t, s.Stop(t.Context()))
		check(t, s.Close())
		stale.End()
		check(t, provider.Shutdown(t.Context()))

		ended := recorder.Ended()
		if len(ended) != 2 || ended[0].Name() != "attempt" {
			t.Fatalf("expected one program attempt in worker %d, got %v", number, ended)
		}
		parent, child := ended[0].Parent(), ended[0].SpanContext()
		if !parent.IsRemote() || parent.SpanID() != origin.SpanID() || child.TraceID() != origin.TraceID() ||
			child.TraceState().String() != state || child.SpanID() == first {
			t.Fatalf("worker %d did not start a distinct child of Run origin %v: parent=%v child=%v", number, origin, parent, child)
		}
		first = child.SpanID()
	}
}

func TestRunTraceOriginForScheduledAndEventStarts(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
	tracer := provider.Tracer("test")
	s := testOpen(t, "", func(cfg *Config) { cfg.Tracer = tracer })
	now := fixedClock(s)
	ctx, ambient := tracer.Start(t.Context(), "ambient")
	defer ambient.End()

	once := spec()
	once.Schedule = Schedule{Kind: ScheduleOnce, At: now.Add(time.Second)}
	_, err := s.CreateTask(ctx, testOwner, "once", once)
	check(t, err)
	periodic := spec()
	periodic.Schedule = Schedule{Kind: ScheduleRecurring, At: now.Add(time.Second), Every: time.Second}
	_, err = s.CreateTask(ctx, testOwner, "periodic", periodic)
	check(t, err)
	*now = now.Add(time.Second)
	check(t, s.scheduleOccurrences(ctx))
	*now = now.Add(time.Second)
	check(t, s.scheduleOccurrences(ctx))
	eventSpec := signalSpec()
	eventSpec.Schedule.Kind = ScheduleEvent
	task := makeTask(t, s, "event", eventSpec)
	delivery := event(task, "event-id")
	started, err := s.acceptSignal(ctx, task, delivery, Signal{})
	check(t, err)
	replayed, err := s.acceptSignal(ctx, task, delivery, Signal{})
	check(t, err)
	if started != replayed {
		t.Fatalf("event replay created Run %q in place of %q", replayed, started)
	}

	spans := recorder.Ended()
	if len(spans) != 4 || !spans[0].Parent().Equal(ambient.SpanContext()) {
		t.Fatalf("expected a request-parented one-shot origin and three autonomous origins, got %v", spans)
	}
	seen := map[trace.TraceID]bool{ambient.SpanContext().TraceID(): true}
	for _, span := range spans[1:] {
		id := span.SpanContext().TraceID()
		if span.Parent().IsValid() || !id.IsValid() || seen[id] {
			t.Fatalf("autonomous occurrence did not start its own trace: %v", span.SpanContext())
		}
		seen[id] = true
	}
}

func TestRunTraceUpgradePreservesQueuedRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), "before-run-tracing.sqlite")
	old := testOpen(t, path)
	task := makeTask(t, old, "task", spec())
	run := makeRun(t, old, task, "run", []byte("prior input"))
	_, err := old.store.(*sqliteStore).db.ExecContext(t.Context(), `ALTER TABLE execution_runs DROP COLUMN trace_context`)
	check(t, err)
	check(t, old.Close())
	upgraded := testOpen(t, path)
	check(t, upgraded.Close())

	provider := sdktrace.NewTracerProvider()
	t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
	tracer := provider.Tracer("test")
	s := testOpen(t, path, func(cfg *Config) {
		cfg.Tracer = tracer
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			if trace.SpanContextFromContext(ctx).IsValid() || in.Run.ID != run.ID || string(in.Run.Input) != "prior input" {
				t.Errorf("upgraded Run acquired an unrelated parent or lost its input: %+v", in.Run)
			}
			return Outcome{}, nil
		})
	})
	startup, span := tracer.Start(t.Context(), "startup")
	defer span.End()
	check(t, s.Start(startup))
	eventually(t, "Run from schema without trace context", func() bool { return readRun(t, s, run.ID).Status == RunSucceeded })
}

func TestRunTraceMarksRolledBackOrigin(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
	s := testOpen(t, "", func(cfg *Config) { cfg.Tracer = provider.Tracer("test-rollback") })
	task := makeTask(t, s, "task", spec())
	_, err := s.store.(*sqliteStore).db.ExecContext(t.Context(), `CREATE TRIGGER fail_trace_dispatch BEFORE INSERT ON execution_runs
		BEGIN SELECT RAISE(ABORT, 'cannot enqueue Run'); END`)
	check(t, err)
	if _, err := s.StartRun(t.Context(), testOwner, task.ID, "run", nil); err == nil {
		t.Fatal("Run creation succeeded despite a failed dispatch insert")
	}
	runs, err := s.ListRuns(t.Context(), testOwner, task.ID)
	check(t, err)
	if len(runs) != 0 {
		t.Fatalf("failed publication left persisted Runs: %+v", runs)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "execution.run.origin" || spans[0].Status().Code != codes.Error {
		t.Fatalf("expected one failed Run origin after rollback, got %v", spans)
	}
}

func TestAcceptedSignalReportsRecordedPublisherLink(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sampler sdktrace.Sampler
		linked  bool
	}{
		{"recorded", sdktrace.AlwaysSample(), true},
		{"not recorded", sdktrace.NeverSample(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(tc.sampler))
			t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
			deliveries := make(chan Delivery, 1)
			var acked bool
			inbox := traceAckInbox{queuedInbox: deliveries, onAck: func() error { acked = true; return nil }}
			var observedID string
			s := testOpen(t, "", func(cfg *Config) {
				cfg.Tracer = provider.Tracer("test-inbox")
				cfg.InboxFor = func(identity.Principal) Inbox { return inbox }
				cfg.DecodeSignal = func(d Delivery) (Signal, error) { return Signal{Payload: d.Payload}, nil }
				cfg.ObserveSignal = func(_ context.Context, runID, outcome string, linked bool) {
					observedID = runID
					if outcome != "event" || linked != tc.linked {
						t.Errorf("accepted signal: outcome=%q publisher_link=%t", outcome, linked)
					}
				}
			})
			spec := signalSpec()
			spec.Schedule.Kind = ScheduleEvent
			task := makeTask(t, s, "event", spec)
			delivery := event(task, "publication")
			delivery.PublisherTraceparent = "00-89abcdef0123456789abcdef01234567-0123456789abcdef-01"
			delivery.Payload = []byte("accepted")
			deliveries <- delivery
			check(t, s.consumeInbox(t.Context(), inbox, bindingForTask(task)))
			runs, err := s.ListRuns(t.Context(), testOwner, task.ID)
			check(t, err)
			if !acked || len(runs) != 1 || observedID != runs[0].ID || string(runs[0].Input) != "accepted" {
				t.Fatalf("ACK=%t observed run=%q committed runs=%v", acked, observedID, runs)
			}
		})
	}
}

func TestRunTraceSettlesInboxBeforeExport(t *testing.T) {
	for _, kind := range []string{"event", "resume"} {
		t.Run(kind, func(t *testing.T) {
			const payload = "accepted"
			var acks, observations int
			target := "execution.run.origin"
			if kind == "resume" {
				target = "execution.run.resume_signal"
			}
			exporter := traceExportFunc(func(span sdktrace.ReadOnlySpan) {
				if span.Name() != target {
					return
				}
				observations++
				if acks == 0 || span.Status().Code == codes.Error {
					t.Errorf("successful %s trace exported before ACK or marked failed: ACK calls=%d status=%v", kind, acks, span.Status())
				}
			})
			provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
			t.Cleanup(func() { check(t, provider.Shutdown(context.Background())) })
			deliveries := make(chan Delivery, 1)
			inbox := traceAckInbox{queuedInbox: deliveries}
			var signal Signal
			s := testOpen(t, "", func(cfg *Config) {
				cfg.Tracer = provider.Tracer("test-inbox")
				cfg.InboxFor = func(identity.Principal) Inbox { return inbox }
				cfg.DecodeSignal = func(d Delivery) (Signal, error) {
					decoded := signal
					decoded.Payload = d.Payload
					return decoded, nil
				}
			})
			spec := signalSpec()
			if kind == "event" {
				spec.Schedule.Kind = ScheduleEvent
			}
			task := makeTask(t, s, "task", spec)
			if kind == "resume" {
				run := makeRun(t, s, task, "run", nil)
				in := claimRun(t, s, run.ID)
				signal = Signal{RunID: run.ID, WaitKey: "wait"}
				check(t, s.PrepareWait(t.Context(), testOwner, run.ID, in.Attempt.ID, signal.WaitKey))
				check(t, s.ParkAttempt(t.Context(), testOwner, run.ID, in.Attempt.ID, signal.WaitKey))
			}
			inbox.onAck = func() error {
				runs, err := s.ListRuns(t.Context(), testOwner, task.ID)
				check(t, err)
				if len(runs) != 1 || runs[0].Status != RunQueued ||
					(kind == "event" && string(runs[0].Input) != payload) ||
					(kind == "resume" && (runs[0].ID != signal.RunID || string(runs[0].Signal) != payload)) {
					t.Fatalf("ACK attempted without committed %s: %+v", kind, runs)
				}
				acks++
				if acks == 1 {
					return ErrStaleLease
				}
				return nil
			}
			delivery := event(task, "publication")
			delivery.Payload = []byte(payload)
			deliveries <- delivery
			check(t, s.consumeInbox(t.Context(), inbox, bindingForTask(task)))
			if acks != 1 || observations != 1 {
				t.Fatalf("stale ACK discarded committed %s observation: acks=%d spans=%d", kind, acks, observations)
			}
			delivery.Token = "renewed"
			deliveries <- delivery
			check(t, s.consumeInbox(t.Context(), inbox, bindingForTask(task)))
			if acks != 2 || observations != 1 {
				t.Fatalf("redelivery did not settle without repeating the %s observation: acks=%d spans=%d", kind, acks, observations)
			}
		})
	}
}

type traceAckInbox struct {
	queuedInbox
	onAck func() error
}

func (b traceAckInbox) Ack(context.Context, Lease) error { return b.onAck() }

type traceExportFunc func(sdktrace.ReadOnlySpan)

func (f traceExportFunc) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	for _, span := range spans {
		f(span)
	}
	return nil
}

func (traceExportFunc) Shutdown(context.Context) error { return nil }
