package app

import (
	"context"
	"errors"
	"os"
	"strings"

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

type commandTraceEnv map[string]string

func (e commandTraceEnv) Get(key string) string { return e[strings.ToUpper(key)] }
func (e commandTraceEnv) Set(key, value string) { e[strings.ToUpper(key)] = value }
func (e commandTraceEnv) Keys() []string        { return propagation.MapCarrier(e).Keys() }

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
	options := []otelgrpc.Option{otelgrpc.WithPropagators(propagation.TraceContext{})}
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
	return []grpc.ServerOption{grpc.StatsHandler(otelgrpc.NewServerHandler(t.grpcOptions()...))}
}

func (t *telemetry) dialOptions() []grpc.DialOption {
	if t == nil {
		return nil
	}
	return []grpc.DialOption{grpc.WithStatsHandler(otelgrpc.NewClientHandler(t.grpcOptions()...))}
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
