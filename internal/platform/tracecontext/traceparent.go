// Package tracecontext handles the bounded W3C parent used across trust boundaries.
package tracecontext

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const Header = "traceparent"

// Parent serializes the current span's W3C parent without propagating vendor state.
func Parent(ctx context.Context) string {
	span := trace.SpanContextFromContext(ctx)
	if !span.IsValid() {
		return ""
	}
	var carrier parentCarrier
	propagation.TraceContext{}.Inject(trace.ContextWithSpanContext(ctx, span.WithTraceState(trace.TraceState{})), &carrier)
	return carrier.parent
}

// Store keeps the existing Run row format: parent, followed by optional W3C
// state on the second line. It never serializes the request context itself.
func Store(ctx context.Context) string {
	var carrier parentCarrier
	propagation.TraceContext{}.Inject(ctx, &carrier)
	if carrier.state != "" {
		return carrier.parent + "\n" + carrier.state
	}
	return carrier.parent
}

// Restore recovers a previously stored Run parent without reviving baggage,
// or letting the worker's ambient span parent an untraced or invalid old row.
func Restore(ctx context.Context, saved string) context.Context {
	parent, state, _ := strings.Cut(saved, "\n")
	span := Parse(parent)
	if span.IsValid() && state != "" {
		if parsed, err := trace.ParseTraceState(state); err == nil {
			span = span.WithTraceState(parsed)
		}
	}
	if baggage.FromContext(ctx).Len() != 0 {
		ctx = baggage.ContextWithoutBaggage(ctx)
	}
	if !span.IsValid() && !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}
	return trace.ContextWithSpanContext(ctx, span)
}

// Propagator accepts and injects only the bounded W3C parent across RPCs.
type Propagator struct{}

func (Propagator) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if parent := Parent(ctx); parent != "" {
		carrier.Set(Header, parent)
	}
}

func (Propagator) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	if multi, ok := carrier.(propagation.ValuesGetter); ok && len(multi.Values(Header)) != 1 {
		return ctx
	}
	if span := Parse(carrier.Get(Header)); span.IsValid() {
		return trace.ContextWithRemoteSpanContext(ctx, span)
	}
	return ctx
}

func (Propagator) Fields() []string { return []string{Header} }

type parentCarrier struct {
	parent, state string
}

func (c *parentCarrier) Get(key string) string {
	switch key {
	case Header:
		return c.parent
	case "tracestate":
		return c.state
	}
	return ""
}

func (c *parentCarrier) Set(key, value string) {
	switch key {
	case Header:
		c.parent = value
	case "tracestate":
		c.state = value
	}
}

func (*parentCarrier) Keys() []string { return []string{Header, "tracestate"} }

// Parse accepts only a canonical version-zero parent, without tracestate or baggage.
func Parse(value string) trace.SpanContext {
	if len(value) != 55 || !strings.HasPrefix(value, "00-") {
		return trace.SpanContext{}
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), &parentCarrier{parent: value})
	return trace.SpanContextFromContext(ctx)
}
