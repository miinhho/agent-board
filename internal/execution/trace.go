package execution

import (
	"context"

	"github.com/miinhho/agent-board/internal/platform/tracecontext"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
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

	return tracecontext.Store(ctx), originSpan{span}
}

func (o originSpan) finish(persistErr error) {
	if o.span == nil {
		return
	}
	if persistErr != nil {
		o.span.SetAttributes(attribute.String("agent_board.run.outcome", "not_committed"))
		o.span.SetStatus(codes.Error, "Run not committed")
	} else {
		o.span.SetAttributes(attribute.String("agent_board.run.outcome", "committed"))
	}
	o.span.End()
}

func (s *Service) runTraceParent(ctx context.Context, saved string) context.Context {
	if s.config.Tracer == nil {
		return ctx
	}
	return tracecontext.Restore(ctx, saved)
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

func startAttemptSpan(ctx context.Context, tracer trace.Tracer, name, runID, attemptID string) (context.Context, trace.Span) {
	if tracer == nil {
		return ctx, nil
	}
	return tracer.Start(ctx, name, trace.WithAttributes(
		attribute.String("agent_board.run.id", runID),
		attribute.String("agent_board.attempt.id", attemptID),
	))
}

func finishAttemptSpan(span trace.Span, key, outcome string, failed bool) {
	if span == nil {
		return
	}
	span.SetAttributes(attribute.String(key, outcome))
	if failed {
		span.SetStatus(codes.Error, outcome)
	}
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
