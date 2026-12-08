package execution

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type originSpan struct{ span trace.Span }

func (s *Service) startRunOrigin(ctx context.Context, runID, trigger string) (string, originSpan) {
	if s.config.Tracer == nil {
		return "", originSpan{}
	}
	attrs := trace.WithAttributes(attribute.String("agent_board.run.id", runID), attribute.String("agent_board.run.trigger", trigger))
	var span trace.Span
	if trigger == "event" || trigger == "recurring" {
		// The consumer and timer have no request parent for this Run.
		ctx, span = s.config.Tracer.Start(ctx, "execution.run.origin", attrs, trace.WithNewRoot())
	} else {
		ctx, span = s.config.Tracer.Start(ctx, "execution.run.origin", attrs)
	}

	// Persist only the two validated W3C trace fields, never the request context.
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	parent := carrier.Get("traceparent")
	if state := carrier.Get("tracestate"); state != "" {
		return parent + "\n" + state, originSpan{span}
	}
	return parent, originSpan{span}
}

func (o originSpan) finish(persistErr error) {
	if o.span == nil {
		return
	}
	if persistErr != nil {
		o.span.SetStatus(codes.Error, "Run not committed")
	}
	o.span.End()
}

func (s *Service) runTraceParent(ctx context.Context, saved string) context.Context {
	if s.config.Tracer == nil {
		return ctx
	}
	// A worker's startup span must not become a Run's parent, even for old rows.
	if trace.SpanContextFromContext(ctx).IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	}
	if saved == "" {
		return ctx
	}
	parent, state, _ := strings.Cut(saved, "\n")
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": parent, "tracestate": state})
}

type RunTrace struct {
	RunID  string
	Parent string
}

// Observe only after the transaction commits; a replay has no transition to report.
func (s *Service) observeRunTransition(name string, run RunTrace) {
	if s.config.Tracer == nil || run.Parent == "" {
		return
	}
	ctx := s.runTraceParent(context.Background(), run.Parent)
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return
	}
	_, span := s.config.Tracer.Start(ctx, name, trace.WithAttributes(attribute.String("agent_board.run.id", run.RunID)))
	span.End()
}

// RunOrigin supplies the trace context to persist with a newly inserted Run.
// A store must not call it for a replay. It may be nil when tracing is off.
type RunOrigin func(runID, trigger string) string

type runOrigins []originSpan

func (s *Service) captureOrigins(ctx context.Context, origins *runOrigins) RunOrigin {
	if s.config.Tracer == nil {
		return nil
	}
	return func(id, trigger string) string {
		parent, span := s.startRunOrigin(ctx, id, trigger)
		*origins = append(*origins, span)
		return parent
	}
}

func (origins runOrigins) finish(err error) {
	for _, span := range origins {
		span.finish(err)
	}
}
