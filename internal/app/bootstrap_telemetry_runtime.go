package app

import (
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/sdk/trace"
)

// The providers own their exporters after the listener-reservation barrier.
// Explicit settings keep the installed profile independent of SDK environment
// defaults without changing the legacy exporter configuration.
func startInstalledTelemetry(exports *bootstrapOTLPExporters) *telemetry {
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
	res := resource.NewSchemaless(attribute.String("service.name", "agent-board"))
	tel := &telemetry{explicit: true}
	if exports.traces != nil {
		tel.traceProvider = trace.NewTracerProvider(trace.WithResource(res), trace.WithSampler(trace.AlwaysSample()),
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
