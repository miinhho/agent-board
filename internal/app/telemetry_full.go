//go:build !sqlite_only

package app

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

func newExplicitTelemetry(ctx context.Context, resources *buildResources, roles []Role, settings *config.OTLPReady) (*telemetry, error) {
	exports, err := newBootstrapOTLPExporters(ctx, settings)
	if err != nil || exports == nil {
		return nil, err
	}
	tel := startInstalledTelemetry(exports, roles, settings)
	resources.own(func() error {
		defer exports.transport.CloseIdleConnections()
		return tel.stop(context.Background())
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
// Explicit settings keep the installed runtime independent of SDK environment defaults.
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
	tel := &telemetry{}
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
