package app

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/trace"
	oteltrace "go.opentelemetry.io/otel/trace"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"go.uber.org/fx"
	"google.golang.org/protobuf/proto"
)

func TestTelemetryExportsSpanOnShutdown(t *testing.T) {
	var exported atomic.Bool
	endpoint := traceTestSink(t, func(message *tracepb.ExportTraceServiceRequest) {
		for _, resource := range message.GetResourceSpans() {
			for _, scope := range resource.GetScopeSpans() {
				for _, span := range scope.GetSpans() {
					if span.GetName() == "finished work" {
						exported.Store(true)
					}
				}
			}
		}
	})
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "none")
	settings := serviceSettings{
		DataDir: t.TempDir(), Gateway: &gatewaySettings{},
		Credentials: []auth.Credential{{Token: strings.Repeat("t", 32), Principal: identity.Actor{Namespace: "tenant", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"}}}},
	}
	base, err := configuredOptions(Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, settings)})
	mustWork(t, err)
	application := fx.New(base, fx.Invoke(func(lc fx.Lifecycle, instrumentation *telemetry) {
		lc.Append(fx.Hook{OnStop: func(ctx context.Context) error {
			_, span := instrumentation.traceProvider.Tracer("test").Start(ctx, "finished work")
			span.End()
			return nil
		}})
	}), fx.NopLogger)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := application.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := application.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if !exported.Load() {
		t.Fatal("shutdown did not export the completed span")
	}
}

func traceTestSink(t *testing.T, accept func(*tracepb.ExportTraceServiceRequest)) string {
	t.Helper()
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		message := new(tracepb.ExportTraceServiceRequest)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/traces" || proto.Unmarshal(raw, message) != nil {
			http.Error(w, "unexpected OTLP request", http.StatusBadRequest)
			return
		}
		accept(message)
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(sink.Close)
	return sink.URL + "/v1/traces"
}

func collectExecutionSpans(t *testing.T, enabled bool) <-chan *tracev1.Span {
	t.Helper()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	if !enabled {
		return nil
	}
	spans := make(chan *tracev1.Span, 12)
	endpoint := traceTestSink(t, func(request *tracepb.ExportTraceServiceRequest) {
		for _, resource := range request.GetResourceSpans() {
			for _, scope := range resource.GetScopeSpans() {
				for _, span := range scope.GetSpans() {
					switch span.GetName() {
					case "execution.program.run", "execution.run.origin", "execution.run.park", "execution.run.resume_signal", "test.program.work":
						select {
						case spans <- span:
						default:
							t.Error("unexpected number of execution spans")
						}
					}
				}
			}
		}
	})
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "none")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	t.Setenv("OTEL_BSP_SCHEDULE_DELAY", "50")
	return spans
}

func verifyRunTrace(t *testing.T, ctx context.Context, first, second map[string]string, spans <-chan *tracev1.Span, traceID, state, outcome string) {
	t.Helper()
	attempts := [2]struct {
		env  map[string]string
		span *tracev1.Span
		work *tracev1.Span
	}{{env: first}, {env: second}}
	for _, attempt := range attempts {
		_, parentOK := attempt.env["TRACEPARENT"]
		_, stateOK := attempt.env["TRACESTATE"]
		_, baggageOK := attempt.env["BAGGAGE"]
		_, authorizationOK := attempt.env["AUTHORIZATION"]
		if spans == nil && (parentOK || stateOK) {
			t.Fatal("program received trace context with tracing disabled")
		}
		if baggageOK || authorizationOK {
			t.Fatal("program received baggage or authorization")
		}
	}
	if spans == nil {
		return
	}

	workIDs := exportProgramSpans(t, ctx, first, second)
	var origin, park, resumeSignal *tracev1.Span
	for origin == nil || park == nil || resumeSignal == nil ||
		attempts[0].span == nil || attempts[1].span == nil || attempts[0].work == nil || attempts[1].work == nil {
		select {
		case span := <-spans:
			switch span.GetName() {
			case "execution.run.origin", "execution.run.park", "execution.run.resume_signal":
				if !hasSpanAttribute(span, "agent_board.run.id", first["AGENT_BOARD_RUN_ID"]) {
					continue
				}
				switch span.GetName() {
				case "execution.run.origin":
					origin = span
				case "execution.run.park":
					park = span
				case "execution.run.resume_signal":
					resumeSignal = span
				}
			case "execution.program.run":
				for i := range attempts {
					if hasSpanAttribute(span, "agent_board.attempt.id", attempts[i].env["AGENT_BOARD_ATTEMPT_ID"]) {
						attempts[i].span = span
					}
				}
			case "test.program.work":
				for i := range workIDs {
					if bytes.Equal(span.GetSpanId(), workIDs[i][:]) {
						attempts[i].work = span
					}
				}
			}
		case <-ctx.Done():
			t.Fatalf("Run, wait transition, attempt, or program span was not exported: %v", ctx.Err())
		}
	}
	if hex.EncodeToString(origin.GetTraceId()) != traceID || len(origin.GetParentSpanId()) == 0 {
		t.Fatal("Run origin did not continue the StartRun request trace")
	}
	for _, transition := range []*tracev1.Span{park, resumeSignal} {
		if !bytes.Equal(transition.GetTraceId(), origin.GetTraceId()) || !bytes.Equal(transition.GetParentSpanId(), origin.GetSpanId()) ||
			len(transition.GetAttributes()) != 1 {
			t.Fatalf("%s did not report the committed Run transition with only the Run ID", transition.GetName())
		}
	}
	links := resumeSignal.GetLinks()
	if len(links) != 1 || hex.EncodeToString(links[0].GetTraceId()) != "abcdef0123456789abcdef0123456789" ||
		hex.EncodeToString(links[0].GetSpanId()) != "abcdef0123456789" || links[0].GetTraceState() != "" ||
		!slices.ContainsFunc(resumeSignal.GetEvents(), func(event *tracev1.Span_Event) bool {
			return event.GetName() == "execution.signal.accepted" && hasOTLPValue(event.GetAttributes(), "agent_board.signal.outcome", outcome)
		}) {
		t.Fatalf("wake signal did not link the publisher with outcome %q: %v", outcome, resumeSignal)
	}
	if bytes.Equal(attempts[0].span.GetSpanId(), attempts[1].span.GetSpanId()) {
		t.Fatal("resumed attempt reused the original attempt span")
	}
	for _, attempt := range attempts {
		if !bytes.Equal(attempt.span.GetTraceId(), origin.GetTraceId()) || !bytes.Equal(attempt.span.GetParentSpanId(), origin.GetSpanId()) {
			t.Fatal("attempt span is not a child of the original Run")
		}
		if !bytes.Equal(attempt.work.GetParentSpanId(), attempt.span.GetSpanId()) ||
			!bytes.Equal(attempt.work.GetTraceId(), attempt.span.GetTraceId()) || attempt.work.GetTraceState() != state {
			t.Fatal("exported program span did not continue its attempt span and trace state")
		}
	}
}

func hasSpanAttribute(span *tracev1.Span, key, value string) bool {
	return slices.ContainsFunc(span.GetAttributes(), func(attribute *commonv1.KeyValue) bool {
		return attribute.GetKey() == key && attribute.GetValue().GetStringValue() == value
	})
}

func exportProgramSpans(t *testing.T, ctx context.Context, first, second map[string]string) [2]oteltrace.SpanID {
	t.Helper()
	exporter, err := otlptracehttp.New(ctx)
	mustWork(t, err)
	program := trace.NewTracerProvider(trace.WithSyncer(exporter))
	defer func() { mustWork(t, program.Shutdown(ctx)) }()
	tracer := program.Tracer("test-program")
	var ids [2]oteltrace.SpanID
	for i, env := range [2]map[string]string{first, second} {
		programCtx := propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{
			"traceparent": env["TRACEPARENT"],
			"tracestate":  env["TRACESTATE"],
		})
		if !oteltrace.SpanContextFromContext(programCtx).IsRemote() {
			t.Fatal("program environment did not contain a valid TRACEPARENT")
		}
		_, span := tracer.Start(programCtx, "test.program.work")
		ids[i] = span.SpanContext().SpanID()
		span.End()
	}
	return ids
}
