package app

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"go.uber.org/fx"
	"google.golang.org/protobuf/proto"
)

func TestTelemetryExportsSpanOnShutdown(t *testing.T) {
	var exported atomic.Bool
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		message := new(tracepb.ExportTraceServiceRequest)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/v1/traces" || proto.Unmarshal(raw, message) != nil {
			http.Error(w, "unexpected OTLP request", http.StatusBadRequest)
			return
		}
		for _, resource := range message.GetResourceSpans() {
			for _, scope := range resource.GetScopeSpans() {
				for _, span := range scope.GetSpans() {
					if span.GetName() == "finished work" {
						exported.Store(true)
					}
				}
			}
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", sink.URL+"/v1/traces")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "none")
	instrumentation, err := startTelemetry()
	if err != nil {
		t.Fatal(err)
	}
	component := fx.Module("execution", fx.Invoke(func(lc fx.Lifecycle) {
		lc.Append(fx.Hook{OnStop: func(ctx context.Context) error {
			_, span := instrumentation.traceProvider.Tracer("test").Start(ctx, "finished work")
			span.End()
			return nil
		}})
	}))
	base, err := options(Config{Role: Execution, Listen: "127.0.0.1:0"}, map[Role]fx.Option{Execution: component})
	if err != nil {
		t.Fatal(err)
	}
	application := fx.New(instrumentation.module(), base, fx.NopLogger)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := application.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := application.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if !exported.Load() {
		t.Fatal("shutdown did not export the completed span")
	}
}
