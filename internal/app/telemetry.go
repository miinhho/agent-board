package app

import (
	"context"
	"errors"
	"os"
	"slices"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	otelmetric "go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	oteltrace "go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type telemetry struct {
	traceProvider *trace.TracerProvider
	meterProvider *metric.MeterProvider
	logProvider   *sdklog.LoggerProvider
	explicit      bool
}

func (t *telemetry) programTracer() oteltrace.Tracer {
	if t == nil || t.traceProvider == nil {
		return nil
	}
	return t.traceProvider.Tracer("agent-board/execution")
}

func startTelemetry() (*telemetry, error) {
	general := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != ""
	logs := os.Getenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT") != ""
	if !general && !logs &&
		os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") == "" {
		return nil, nil
	}
	ctx := context.Background()
	res, err := resource.New(ctx, resource.WithFromEnv(), resource.WithTelemetrySDK())
	if err != nil {
		return nil, err
	}
	t := &telemetry{}
	if general || os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") != "" {
		exporter, err := otlptracehttp.New(ctx)
		if err != nil {
			return nil, err
		}
		t.traceProvider = trace.NewTracerProvider(trace.WithResource(res), trace.WithBatcher(exporter))
	}
	if general || os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") != "" {
		exporter, err := otlpmetrichttp.New(ctx)
		if err != nil {
			return nil, errors.Join(err, t.stop(ctx))
		}
		t.meterProvider = metric.NewMeterProvider(metric.WithResource(res), metric.WithReader(metric.NewPeriodicReader(exporter)))
	}
	if general || logs {
		exporter, err := otlploghttp.New(ctx)
		if err != nil {
			return nil, errors.Join(err, t.stop(ctx))
		}
		t.logProvider = sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)))
	}
	return t, nil
}

func (t *telemetry) grpcOptions() []otelgrpc.Option {
	options := []otelgrpc.Option{otelgrpc.WithPropagators(grpcTracePropagator{})}
	if t.traceProvider != nil {
		options = append(options, otelgrpc.WithTracerProvider(t.traceProvider))
	} else if t.explicit {
		options = append(options, otelgrpc.WithTracerProvider(tracenoop.NewTracerProvider()))
	}
	if t.meterProvider != nil {
		options = append(options, otelgrpc.WithMeterProvider(t.meterProvider))
	} else if t.explicit {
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

func newAppTelemetry(lc fx.Lifecycle, resources *buildResources) (*telemetry, error) {
	tel, err := startTelemetry()
	if err == nil && tel != nil {
		resources.own(lc, tel.stop)
	}
	return tel, err
}

func newExplicitTelemetry(ctx context.Context, lc fx.Lifecycle, resources *buildResources, roles []Role, settings *config.OTLPReady) (*telemetry, error) {
	exports, err := newBootstrapOTLPExporters(ctx, settings)
	if err != nil || exports == nil {
		return nil, err
	}
	tel := startInstalledTelemetry(exports, roles, settings)
	resources.own(lc, func(ctx context.Context) error {
		defer exports.transport.CloseIdleConnections()
		return tel.stop(ctx)
	})
	return tel, nil
}

func (t *telemetry) stop(ctx context.Context) error {
	var traceErr, metricErr, logErr error
	if t.traceProvider != nil {
		traceErr = t.traceProvider.Shutdown(ctx)
	}
	if t.meterProvider != nil {
		metricErr = t.meterProvider.Shutdown(ctx)
	}
	if t.logProvider != nil {
		logErr = t.logProvider.Shutdown(ctx)
	}
	return errors.Join(traceErr, metricErr, logErr)
}

// The providers own their exporters after the listener-reservation barrier.
// Explicit settings keep the installed profile independent of SDK environment
// defaults without changing the legacy exporter configuration.
func startInstalledTelemetry(exports *bootstrapOTLPExporters, roles []Role, settings *config.OTLPReady) *telemetry {
	if exports == nil {
		return nil
	}
	const (
		exportTimeout = 5 * time.Second
		batchInterval = time.Second
		attributes    = 128
		valueLength   = 4096
		queueSize     = 2048
		batchSize     = 512
	)
	roleNames := make([]string, 0, len(roles))
	for _, role := range roles {
		roleNames = append(roleNames, string(role))
	}
	slices.Sort(roleNames)
	res := resource.NewSchemaless(
		attribute.String("service.name", "agent-board"),
		attribute.StringSlice("agent_board.roles", roleNames),
	)
	tel := &telemetry{explicit: true}
	if exports.traces != nil {
		sampler := trace.AlwaysSample()
		if ratio := settings.TraceSampleRatio; ratio != nil {
			// Sample consistently by trace ID, even when an external caller sets
			// the sampled flag. Zero is therefore an explicit opt-out.
			sampler = trace.TraceIDRatioBased(*ratio)
		}
		tel.traceProvider = trace.NewTracerProvider(trace.WithResource(res), trace.WithSampler(sampler),
			trace.WithRawSpanLimits(trace.SpanLimits{AttributeValueLengthLimit: valueLength, AttributeValueDepthLimit: 8,
				AttributeCountLimit: attributes, EventCountLimit: 128, LinkCountLimit: 128, AttributePerEventCountLimit: attributes, AttributePerLinkCountLimit: attributes}),
			trace.WithBatcher(exports.traces, trace.WithMaxQueueSize(queueSize), trace.WithMaxExportBatchSize(batchSize),
				trace.WithBatchTimeout(batchInterval), trace.WithExportTimeout(exportTimeout)))
	}
	if exports.metrics != nil {
		tel.meterProvider = metric.NewMeterProvider(metric.WithResource(res), metric.WithCardinalityLimit(2000),
			metric.WithReader(metric.NewPeriodicReader(exports.metrics, metric.WithInterval(10*time.Second), metric.WithTimeout(exportTimeout))))
	}
	if exports.logs != nil {
		tel.logProvider = sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithAttributeCountLimit(attributes), sdklog.WithAttributeValueLengthLimit(valueLength),
			sdklog.WithProcessor(sdklog.NewBatchProcessor(exports.logs, sdklog.WithMaxQueueSize(queueSize), sdklog.WithExportMaxBatchSize(batchSize),
				sdklog.WithExportInterval(batchInterval), sdklog.WithExportTimeout(exportTimeout))))
	}
	return tel
}
