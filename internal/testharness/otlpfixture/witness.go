// Package otlpfixture sends and recognizes known OTLP payloads in test collectors.
package otlpfixture

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
	logpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

const receipt = "explicit-collector-receipt"

// Matches reports whether the selected signal carries the fixture payload.
func Matches(path string, data []byte) bool {
	switch path {
	case "/v1/traces":
		var message tracepb.ExportTraceServiceRequest
		if proto.Unmarshal(data, &message) == nil {
			for _, resources := range message.ResourceSpans {
				for _, scope := range resources.ScopeSpans {
					for _, span := range scope.Spans {
						if span.Name == receipt {
							return true
						}
					}
				}
			}
		}
	case "/v1/metrics":
		var message metricpb.ExportMetricsServiceRequest
		if proto.Unmarshal(data, &message) == nil {
			for _, resources := range message.ResourceMetrics {
				for _, scope := range resources.ScopeMetrics {
					for _, metric := range scope.Metrics {
						if metric.Name == receipt {
							return true
						}
					}
				}
			}
		}
	case "/v1/logs":
		var message logpb.ExportLogsServiceRequest
		if proto.Unmarshal(data, &message) == nil {
			for _, resources := range message.ResourceLogs {
				for _, scope := range resources.ScopeLogs {
					for _, record := range scope.LogRecords {
						if record.GetBody().GetStringValue() == receipt {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func ExportTrace(ctx context.Context, exporter sdktrace.SpanExporter) error {
	span := tracetest.SpanStub{Name: receipt, SpanContext: oteltrace.NewSpanContext(oteltrace.SpanContextConfig{TraceID: oteltrace.TraceID{1}, SpanID: oteltrace.SpanID{1}})}
	return exporter.ExportSpans(ctx, []sdktrace.ReadOnlySpan{span.Snapshot()})
}

func ExportMetric(ctx context.Context, exporter sdkmetric.Exporter) error {
	return exporter.Export(ctx, &metricdata.ResourceMetrics{Resource: resource.Empty(), ScopeMetrics: []metricdata.ScopeMetrics{{Metrics: []metricdata.Metrics{{
		Name: receipt, Data: metricdata.Gauge[int64]{DataPoints: []metricdata.DataPoint[int64]{{Value: 1}}},
	}}}}})
}

func ExportLog(ctx context.Context, exporter sdklog.Exporter) error {
	var record sdklog.Record
	record.SetBody(attribute.StringValue(receipt))
	return exporter.Export(ctx, []sdklog.Record{record})
}
