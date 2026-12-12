package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	otelmetric "go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	oteltrace "go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type telemetry struct {
	traceProvider interface {
		oteltrace.TracerProvider
		Shutdown(context.Context) error
	}
	meterProvider interface {
		otelmetric.MeterProvider
		Shutdown(context.Context) error
	}
	logProvider interface {
		log.LoggerProvider
		Shutdown(context.Context) error
	}
}

func (t *telemetry) programTracer() oteltrace.Tracer {
	if t == nil || t.traceProvider == nil {
		return nil
	}
	return t.traceProvider.Tracer("agent-board/execution")
}

func (t *telemetry) grpcOptions() []otelgrpc.Option {
	options := []otelgrpc.Option{otelgrpc.WithPropagators(grpcTracePropagator{})}
	if t.traceProvider != nil {
		options = append(options, otelgrpc.WithTracerProvider(t.traceProvider))
	} else {
		options = append(options, otelgrpc.WithTracerProvider(tracenoop.NewTracerProvider()))
	}
	if t.meterProvider != nil {
		options = append(options, otelgrpc.WithMeterProvider(t.meterProvider))
	} else {
		options = append(options, otelgrpc.WithMeterProvider(metricnoop.NewMeterProvider()))
	}
	return options
}

func (t *telemetry) serverOptions() []grpc.ServerOption {
	if t == nil {
		return nil
	}
	return []grpc.ServerOption{grpc.StatsHandler(safeTraceStats{otelgrpc.NewServerHandler(t.grpcOptions()...)})}
}

func (t *telemetry) dialOptions() []grpc.DialOption {
	if t == nil {
		return nil
	}
	return []grpc.DialOption{grpc.WithStatsHandler(safeTraceStats{otelgrpc.NewClientHandler(t.grpcOptions()...)})}
}

type grpcTracePropagator struct{ tracecontext.Propagator }

func (p grpcTracePropagator) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	// otelgrpc's carrier only exposes the first value. Reject ambiguous parents
	// without rewriting request metadata that domain handlers also inspect.
	if len(metadata.ValueFromIncomingContext(ctx, tracecontext.Header)) != 1 {
		return ctx
	}
	return p.Propagator.Extract(ctx, carrier)
}

type safeTraceStats struct{ stats.Handler }

func (h safeTraceStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if end, ok := event.(*stats.End); ok && end.Error != nil {
		// Preserve the numeric gRPC outcome, not user or provider error text.
		// Do not modify what the caller receives or what other handlers see.
		clean := *end
		code := status.Code(end.Error)
		clean.Error = status.Error(code, code.String())
		event = &clean
	}
	h.Handler.HandleRPC(ctx, event)
}

func (t *telemetry) signalObserver() (func(context.Context, string, string, bool), error) {
	if t == nil || (t.logProvider == nil && t.meterProvider == nil) {
		return nil, nil
	}
	var logger log.Logger
	if t.logProvider != nil {
		logger = t.logProvider.Logger("agent-board/execution")
	}
	var counter otelmetric.Int64Counter
	if t.meterProvider != nil {
		var err error
		counter, err = t.meterProvider.Meter("agent-board/execution").Int64Counter("agent_board.execution.signal.accepted")
		if err != nil {
			return nil, err
		}
	}
	return func(ctx context.Context, runID, outcome string, linked bool) {
		const outcomeKey = "agent_board.signal.outcome"
		const linkKey = "agent_board.signal.publisher_link"
		if counter != nil {
			counter.Add(ctx, 1, otelmetric.WithAttributes(attribute.String(outcomeKey, outcome), attribute.Bool(linkKey, linked)))
		}
		if logger != nil {
			var record log.Record
			record.SetEventName("execution.signal.accepted")
			record.SetSeverity(log.SeverityInfo)
			record.AddAttributes(attribute.String("agent_board.run.id", runID), attribute.String(outcomeKey, outcome), attribute.Bool(linkKey, linked))
			logger.Emit(ctx, record)
		}
	}, nil
}
