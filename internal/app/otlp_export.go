//go:build !sqlite_only

package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/otlphttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/trace"
)

type bootstrapOTLPExporters struct {
	traces    trace.SpanExporter
	metrics   metric.Exporter
	logs      sdklog.Exporter
	transport *http.Transport
}

func newBootstrapOTLPExporters(ctx context.Context, ready *config.OTLPReady) (*bootstrapOTLPExporters, error) {
	if ready == nil {
		return nil, nil
	}
	if err := ready.Signals.RejectAmbient(); err != nil {
		return nil, err
	}
	transport := directhttp.NewTransport()
	transport.TLSClientConfig = ready.TLS.Clone()
	out := &bootstrapOTLPExporters{transport: transport}
	for i, endpoint := range ready.Endpoints {
		if endpoint == "" {
			continue
		}
		signal := config.OTLPSignalName(i)
		client := &http.Client{
			Transport:     otlphttp.Bind(transport, endpoint, signal, ready.HeaderName, ready.HeaderValue),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Timeout:       10 * time.Second,
		}
		var err error
		switch signal {
		case "traces":
			var exporter trace.SpanExporter
			exporter, err = otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint), otlptracehttp.WithHeaders(nil), otlptracehttp.WithHTTPClient(client))
			if err == nil {
				out.traces = exporter
			}
		case "metrics":
			var exporter metric.Exporter
			exporter, err = otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(endpoint), otlpmetrichttp.WithHeaders(nil), otlpmetrichttp.WithHTTPClient(client))
			if err == nil {
				out.metrics = exporter
			}
		case "logs":
			var exporter sdklog.Exporter
			exporter, err = otlploghttp.New(ctx, otlploghttp.WithEndpointURL(endpoint), otlploghttp.WithHeaders(nil), otlploghttp.WithHTTPClient(client))
			if err == nil {
				out.logs = exporter
			}
		}
		if err != nil {
			_ = out.shutdown(ctx)
			return nil, fmt.Errorf("cannot construct OTLP %s exporter", signal)
		}
	}
	return out, nil
}

func (e *bootstrapOTLPExporters) shutdown(ctx context.Context) error {
	defer e.transport.CloseIdleConnections()
	var traceErr, metricErr, logErr error
	if e.traces != nil {
		traceErr = e.traces.Shutdown(ctx)
	}
	if e.metrics != nil {
		metricErr = e.metrics.Shutdown(ctx)
	}
	if e.logs != nil {
		logErr = e.logs.Shutdown(ctx)
	}
	return errors.Join(traceErr, metricErr, logErr)
}
