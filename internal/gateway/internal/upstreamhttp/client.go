// Package upstreamhttp defines the outbound policy shared by Gateway adapters.
package upstreamhttp

import (
	"context"
	"net/http"
	"time"

	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"go.opentelemetry.io/otel/trace"
)

const Timeout = 30 * time.Second

// NewClient applies the Gateway policy to the supplied transport. It uses
// the shared default client when no transport is supplied.
func NewClient(transport http.RoundTripper) *http.Client {
	if transport == nil {
		return defaultClient
	}
	client := *defaultClient
	client.Transport = transport
	return &client
}

// The client has no cookie jar and never follows redirects.
var defaultClient = &http.Client{
	Transport: directhttp.NewTransport(),
	Timeout:   Timeout,
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// Context keeps the deadline, cancellation, and span identity, but drops
// tracestate and all other ingress values. SDKs can still attach their own
// outbound context values.
func Context(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(StreamContext(parent), Timeout)
}

// StreamContext preserves cancellation and the caller's deadline without imposing
// the unary timeout on a healthy long-lived response.
func StreamContext(parent context.Context) context.Context {
	var ctx context.Context = noValues{parent}
	if span := trace.SpanContextFromContext(parent); span.IsValid() {
		ctx = trace.ContextWithSpanContext(ctx, span.WithTraceState(trace.TraceState{}))
	}
	return ctx
}

type noValues struct{ context.Context }

func (noValues) Value(any) any { return nil }
