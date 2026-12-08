// Package tracecontext handles the bounded W3C parent used across trust boundaries.
package tracecontext

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const Header = "traceparent"

// Parse accepts only a canonical version-zero parent, without tracestate or baggage.
func Parse(value string) trace.SpanContext {
	if len(value) != 55 || !strings.HasPrefix(value, "00-") {
		return trace.SpanContext{}
	}
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{Header: value})
	return trace.SpanContextFromContext(ctx)
}
