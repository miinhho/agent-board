package app

import (
	"net/http"
	"time"

	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type gatewayTelemetry struct {
	tracer            trace.Tracer
	request, upstream metric.Float64Histogram
}

func newGatewayTelemetry(t *telemetry) (*gatewayTelemetry, error) {
	if t == nil || (t.traceProvider == nil && t.meterProvider == nil) {
		return nil, nil
	}
	g := new(gatewayTelemetry)
	if t.traceProvider != nil {
		g.tracer = t.traceProvider.Tracer("agent-board/gateway")
	}
	if t.meterProvider != nil {
		meter := t.meterProvider.Meter("agent-board/gateway")
		var err error
		g.request, err = meter.Float64Histogram("agent_board.gateway.request.duration", metric.WithUnit("s"))
		if err != nil {
			return nil, err
		}
		g.upstream, err = meter.Float64Histogram("agent_board.gateway.upstream.duration", metric.WithUnit("s"),
			metric.WithDescription("Time to upstream response headers"))
		if err != nil {
			return nil, err
		}
	}
	return g, nil
}

func (g *gatewayTelemetry) handler(protocol string, next http.Handler) http.Handler {
	if g == nil {
		return next
	}
	name := "gateway." + protocol + ".http"
	attrs := attribute.NewSet(attribute.String("agent_board.gateway.protocol", protocol))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		var span trace.Span
		if g.tracer != nil {
			var parent trace.SpanContext
			if values := r.Header.Values(tracecontext.Header); len(values) == 1 {
				parent = tracecontext.Parse(values[0])
			}
			ctx, span = g.tracer.Start(trace.ContextWithRemoteSpanContext(ctx, parent), name,
				trace.WithSpanKind(trace.SpanKindServer))
			defer span.End()
			r = r.WithContext(ctx)
		}
		if g.request != nil {
			started := time.Now()
			defer func() { g.request.Record(ctx, time.Since(started).Seconds(), metric.WithAttributeSet(attrs)) }()
		}
		next.ServeHTTP(w, r)
	})
}

func (g *gatewayTelemetry) upstreamTransport(protocol string, base http.RoundTripper) http.RoundTripper {
	if g == nil {
		return base
	}
	return gatewayUpstreamTransport{base: base, gateway: g, name: "gateway." + protocol + ".upstream",
		attrs: attribute.NewSet(attribute.String("agent_board.gateway.protocol", protocol))}
}

type gatewayUpstreamTransport struct {
	base    http.RoundTripper
	gateway *gatewayTelemetry
	name    string
	attrs   attribute.Set
}

func (u gatewayUpstreamTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	ctx := r.Context()
	var span trace.Span
	if u.gateway.tracer != nil {
		ctx, span = u.gateway.tracer.Start(ctx, u.name, trace.WithSpanKind(trace.SpanKindClient))
		defer span.End()
		r = r.Clone(ctx)
		// Use a private carrier; only the downstream parent may leave Gateway.
		carrier := propagation.MapCarrier{}
		propagation.TraceContext{}.Inject(ctx, carrier)
		r.Header.Del("tracestate")
		r.Header.Del("baggage")
		r.Header.Set(tracecontext.Header, carrier.Get(tracecontext.Header))
	}
	if u.gateway.upstream != nil {
		started := time.Now()
		defer func() {
			u.gateway.upstream.Record(ctx, time.Since(started).Seconds(), metric.WithAttributeSet(u.attrs))
		}()
	}
	response, err := u.base.RoundTrip(r)
	if span != nil && (err != nil || response.StatusCode >= 400) {
		span.SetStatus(codes.Error, "upstream request failed")
	}
	return response, err
}
