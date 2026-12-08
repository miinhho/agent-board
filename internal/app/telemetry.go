package app

import (
	"context"
	"errors"
	"os"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

type telemetry struct {
	traceProvider *trace.TracerProvider
	meterProvider *metric.MeterProvider
}

func startTelemetry() (*telemetry, error) {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" &&
		os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT") == "" {
		return nil, nil
	}
	ctx := context.Background()
	res, err := resource.New(ctx, resource.WithFromEnv(), resource.WithTelemetrySDK())
	if err != nil {
		return nil, err
	}
	general := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != ""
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
	return t, nil
}

func (t *telemetry) grpcOptions() []otelgrpc.Option {
	options := []otelgrpc.Option{otelgrpc.WithPropagators(propagation.TraceContext{})}
	if t.traceProvider != nil {
		options = append(options, otelgrpc.WithTracerProvider(t.traceProvider))
	}
	if t.meterProvider != nil {
		options = append(options, otelgrpc.WithMeterProvider(t.meterProvider))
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

func (t *telemetry) module() fx.Option {
	if t == nil {
		return fx.Options()
	}
	return fx.Module("telemetry", fx.Invoke(func(lifecycle fx.Lifecycle) {
		lifecycle.Append(fx.Hook{OnStop: t.stop})
	}))
}

func (t *telemetry) stop(ctx context.Context) error {
	var traceErr, metricErr error
	if t.traceProvider != nil {
		traceErr = t.traceProvider.Shutdown(ctx)
	}
	if t.meterProvider != nil {
		metricErr = t.meterProvider.Shutdown(ctx)
	}
	return errors.Join(traceErr, metricErr)
}
