package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"go.uber.org/fx"
	"google.golang.org/protobuf/proto"
)

func TestTelemetryExportsSpanOnShutdown(t *testing.T) {
	var exported atomic.Bool
	collector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	}))
	t.Cleanup(collector.Close)
	roots := x509.NewCertPool()
	roots.AddCert(collector.Certificate())
	settings := &config.OTLPReady{
		Endpoints: [3]string{collector.URL + "/v1/traces"},
		Signals:   config.ParseOTLPSignals([]string{"traces"}),
		TLS:       &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	application := fx.New(fx.NopLogger,
		fx.Provide(func(lc fx.Lifecycle) (*telemetry, error) {
			resources := new(buildResources)
			instrumentation, err := newExplicitTelemetry(ctx, lc, resources, []Role{Gateway}, settings)
			resources.useLifecycle(lc)
			return instrumentation, err
		}),
		fx.Invoke(func(lc fx.Lifecycle, instrumentation *telemetry) {
			lc.Append(fx.Hook{OnStop: func(ctx context.Context) error {
				_, span := instrumentation.traceProvider.Tracer("test").Start(ctx, "finished work")
				span.End()
				return nil
			}})
		}),
	)
	mustWork(t, application.Start(ctx))
	mustWork(t, application.Stop(ctx))
	if !exported.Load() {
		t.Fatal("shutdown did not export the completed span")
	}
}
