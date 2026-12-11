package app

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/vault"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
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

const (
	otlpObserverChild = "AGENT_BOARD_TEST_BOOTSTRAP_OTLP_CHILD"
	otlpAmbientFile   = "synthetic-ambient-file-not-to-be-opened.pem"
	otlpReceipt       = "explicit-collector-receipt"
)

func TestBootstrapOTLPExportersUseOnlyExplicitTLS(t *testing.T) {
	switch os.Getenv(otlpObserverChild) {
	case "control":
		// The pinned SDK attempts this read before explicit HTTP options. An
		// absent file makes that attempt observable in the child's stderr.
		t.Setenv("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", filepath.Join(t.TempDir(), otlpAmbientFile))
		exporter, err := otlptracehttp.New(t.Context(), otlptracehttp.WithHTTPClient(&http.Client{}))
		mustWork(t, err)
		mustWork(t, exporter.Shutdown(t.Context()))
		return
	case "explicit":
		checkBootstrapOTLPExporters(t)
		return
	}
	// Isolate the proxy environment cache and the SDK instrumentation observer.
	for _, mode := range []string{"control", "explicit"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			binary, err := os.Executable()
			mustWork(t, err)
			cmd := exec.CommandContext(ctx, binary, "-test.run=^TestBootstrapOTLPExportersUseOnlyExplicitTLS$", "-test.v")
			cmd.Env = append(cmd.Environ(), otlpObserverChild+"="+mode)
			output, err := cmd.CombinedOutput()
			if bytes.Contains(output, []byte(otlpFixtureHeader)) {
				t.Fatal("exporter diagnostics contained the collector credential")
			}
			if err != nil {
				t.Fatalf("isolated OTLP fixture: %v\n%s", err, output)
			}
			read := bytes.Contains(output, []byte("read tls ca cert file")) && bytes.Contains(output, []byte(otlpAmbientFile))
			if read != (mode == "control") || mode == "explicit" && bytes.Contains(output, []byte(otlpAmbientFile)) {
				t.Fatal("ambient file read was either not observed in the control or was attempted by the explicit constructor")
			}
		})
	}
}

func checkBootstrapOTLPExporters(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	const name = "collector.example.test"
	const fakeReason = "reflected credential in collector diagnostics: " + otlpFixtureHeader
	const (
		success = iota
		nonSuccess
		partialSuccess
		redirectToOtherOrigin
		redirectToOtherSignal
		oversized
	)
	var proxyHits, redirectHits, requests atomic.Int32
	var reply atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || !strings.HasPrefix(r.Host, name+":") {
			t.Error("unexpected proxy target")
		}
		proxyHits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer proxy.Close()
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	t.Setenv("OTEL_GO_X_OBSERVABILITY", "true")
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithResource(resource.Empty()))
	otel.SetMeterProvider(mp)
	defer func() { _ = mp.Shutdown(ctx) }()

	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer other.Close()
	ca, signer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf, _ := bootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageServerAuth, name)
	client, clientKey := bootstrapTestCertificate(t, 3, ca.Leaf, signer, x509.ExtKeyUsageClientAuth)
	clientRoots := x509.NewCertPool()
	clientRoots.AddCert(ca.Leaf)
	collector := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v1/") || r.URL.Path == "/v1/unselected" {
			redirectHits.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		requests.Add(1)
		if r.Method != http.MethodPost || r.TLS == nil || r.TLS.ServerName != name || len(r.TLS.VerifiedChains) != 1 || !r.TLS.VerifiedChains[0][0].Equal(client.Leaf) {
			t.Error("collector did not receive the expected HTTPS client identity")
		}
		if r.Header.Get("Authorization") != otlpFixtureHeader || r.Header.Get("Content-Type") != "application/x-protobuf" {
			t.Error("collector did not receive exactly the configured exporter credential and protocol")
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		if err != nil || bytes.Contains(body, []byte(otlpFixtureHeader)) || !bootstrapOTLPWitness(r.URL.Path, body) {
			t.Error("collector did not receive the expected signal payload without embedded credentials")
		}
		switch reply.Load() {
		case success:
			w.WriteHeader(http.StatusOK)
		case nonSuccess:
			// Exercise both the arbitrary HTTP/1 status reason phrase and body.
			conn, buf, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error("could not inject collector status text")
				return
			}
			defer func() { _ = conn.Close() }()
			_, _ = io.WriteString(buf, "HTTP/1.1 400 "+fakeReason+"\r\nConnection: close\r\n\r\n"+fakeReason)
			_ = buf.Flush()
		case partialSuccess:
			var response proto.Message
			switch r.URL.Path {
			case "/v1/traces":
				response = &tracepb.ExportTraceServiceResponse{PartialSuccess: &tracepb.ExportTracePartialSuccess{RejectedSpans: 7, ErrorMessage: fakeReason}}
			case "/v1/metrics":
				response = &metricpb.ExportMetricsServiceResponse{PartialSuccess: &metricpb.ExportMetricsPartialSuccess{RejectedDataPoints: 8, ErrorMessage: fakeReason}}
			case "/v1/logs":
				response = &logpb.ExportLogsServiceResponse{PartialSuccess: &logpb.ExportLogsPartialSuccess{RejectedLogRecords: 9, ErrorMessage: fakeReason}}
			}
			data, err := proto.Marshal(response)
			if err != nil {
				t.Error("could not encode partial collector success")
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(data)
		case redirectToOtherOrigin:
			w.Header().Set("Location", other.URL+"/unselected")
			w.WriteHeader(http.StatusTemporaryRedirect)
			_, _ = io.WriteString(w, fakeReason)
		case redirectToOtherSignal:
			w.Header().Set("Location", "/v1/unselected")
			w.WriteHeader(http.StatusTemporaryRedirect)
		case oversized:
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = io.WriteString(w, strings.Repeat("a", bootstrapOTLPResponseLimit+1))
		}
	}))
	collector.TLS = &tls.Config{Certificates: []tls.Certificate{leaf}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientRoots}
	collector.StartTLS()
	defer collector.Close()
	_, port, err := net.SplitHostPort(collector.Listener.Addr().String())
	mustWork(t, err)
	authority := net.JoinHostPort(name, port)
	origin := "https://" + authority

	ambient := &http.Transport{Proxy: http.ProxyFromEnvironment}
	defer ambient.CloseIdleConnections()
	probe, err := http.NewRequestWithContext(ctx, http.MethodGet, origin, nil)
	mustWork(t, err)
	if resp, err := (&http.Client{Transport: ambient}).Do(probe); err == nil {
		_ = resp.Body.Close()
		t.Fatal("ambient proxy control unexpectedly reached the collector")
	}
	if proxyHits.Load() != 1 {
		t.Fatal("ambient proxy control was not exercised")
	}

	signals := []string{"traces", "metrics", "logs"}
	manifest := bootstrapOTLPManifest{
		Origin: origin, Signals: signals, CA: "collector-ca.pem",
		HeaderRef: &vault.Ref{ID: otlpHeaderID, Type: vault.OTLPHeader},
		ClientTLS: &bootstrapKeyPair{Cert: "collector-client.pem", KeyRef: vault.Ref{ID: otlpClientKeyID, Type: vault.OTLPClientKey}},
	}
	plan, err := manifest.plan(t.TempDir())
	mustWork(t, err)
	binding := bootstrapOTLPDestination{Origin: origin, Signals: signals}
	headerJSON, err := json.Marshal(bootstrapOTLPHeader{Destination: binding, Name: "Authorization", Value: otlpFixtureHeader})
	mustWork(t, err)
	clientJSON, err := json.Marshal(bootstrapOTLPClientKey{Destination: binding, KeyPEM: bootstrapTestKey(t, clientKey)})
	mustWork(t, err)
	snapshot, err := vault.NewSnapshot(vault.Binding{ScopeID: "collector-fixture", Roles: []string{"inbox"}}, 1, map[vault.EntryID]vault.Entry{
		otlpHeaderID: {Type: vault.OTLPHeader, Value: headerJSON}, otlpClientKeyID: {Type: vault.OTLPClientKey, Value: clientJSON},
	})
	mustWork(t, err)
	ready, err := plan.preflight(snapshot, strings.NewReader(bootstrapTestCertificatePEM(ca)), strings.NewReader(bootstrapTestCertificatePEM(client)), new(bootstrapTLSKeys))
	mustWork(t, err)

	t.Run("omitted", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", origin)
		got, err := newBootstrapOTLPExporters(ctx, nil)
		if err != nil || got != nil {
			t.Fatal("ambient OTLP endpoint activated an omitted exporter")
		}
	})
	t.Run("ambient file added after preflight", func(t *testing.T) {
		t.Setenv("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE", filepath.Join(t.TempDir(), otlpAmbientFile))
		exporters, err := newBootstrapOTLPExporters(ctx, ready)
		if exporters != nil || err == nil || !strings.Contains(err.Error(), "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE") || strings.Contains(err.Error(), otlpAmbientFile) {
			t.Fatal("explicit exporter did not reject the ambient CA locator safely")
		}
	})

	exporters, err := newBootstrapOTLPExporters(ctx, ready)
	mustWork(t, err)
	defer func() { mustWork(t, exporters.shutdown(ctx)) }()
	dial := exporters.transport.DialContext
	exporters.transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		// Only the fixture's configured hostname maps to loopback. A mistaken
		// proxy remains reachable and trips the positive-control counter.
		if address == authority {
			address = collector.Listener.Addr().String()
		}
		return dial(ctx, network, address)
	}

	for _, tc := range []struct {
		name string
		mode int32
		all  bool
		want [3]string
	}{
		{name: "full success", mode: success, all: true},
		{name: "non-2xx", mode: nonSuccess, all: true, want: [3]string{"400 Bad Request", "400 Bad Request", "400 Bad Request"}},
		{name: "partial success", mode: partialSuccess, all: true, want: [3]string{"7 spans rejected", "8 metric data points rejected", "9 logs rejected"}},
		{name: "other origin", mode: redirectToOtherOrigin, want: [3]string{"307 Temporary Redirect"}},
		{name: "other signal", mode: redirectToOtherSignal, want: [3]string{"307 Temporary Redirect"}},
		{name: "oversized response", mode: oversized, want: [3]string{"invalid OTLP collector response"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply.Store(tc.mode)
			before := requests.Load()
			count := 1
			if tc.all {
				count = 3
			}
			for i := range count {
				err := exportBootstrapOTLPWitness(ctx, exporters, i)
				if tc.want[i] == "" {
					mustWork(t, err)
				} else if err == nil || !strings.Contains(err.Error(), tc.want[i]) || strings.Contains(err.Error(), otlpFixtureHeader) {
					t.Fatal("collector failure was lost or exposed sensitive diagnostics")
				}
			}
			if requests.Load() != before+int32(count) || redirectHits.Load() != 0 || proxyHits.Load() != 1 {
				t.Fatal("export did not reach exactly the selected collector endpoints, or used a redirect or proxy")
			}
		})
	}
	var observations metricdata.ResourceMetrics
	mustWork(t, reader.Collect(ctx, &observations))
	raw, err := json.Marshal(&observations)
	mustWork(t, err)
	if bytes.Contains(raw, []byte(otlpFixtureHeader)) {
		t.Fatal("SDK export instrumentation exposed collector credentials")
	}
	sawFailure := false
	for _, scope := range observations.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "otel.sdk.exporter.operation.duration" {
				continue
			}
			if histogram, ok := m.Data.(metricdata.Histogram[float64]); ok {
				for _, point := range histogram.DataPoints {
					value, ok := point.Attributes.Value("http.response.status_code")
					sawFailure = sawFailure || ok && value.AsInt64() == http.StatusBadRequest
				}
			}
		}
	}
	if !sawFailure {
		t.Fatal("SDK export instrumentation did not observe the collector's numeric failure")
	}
	t.Run("explicit without auth", func(t *testing.T) {
		var hits atomic.Int32
		public := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
			if r.Header.Get("Authorization") != "" || len(r.TLS.PeerCertificates) != 0 || err != nil || !bootstrapOTLPWitness(r.URL.Path, body) {
				t.Error("collector received ambient credentials or did not receive the trace")
			}
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		public.TLS = &tls.Config{Certificates: []tls.Certificate{leaf}, ClientAuth: tls.RequestClientCert}
		public.StartTLS()
		defer public.Close()
		t.Setenv("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "Authorization=fixture-unselected")
		plan, err := (&bootstrapOTLPManifest{Origin: public.URL, Signals: []string{"traces"}, CA: "collector-ca.pem"}).plan(t.TempDir())
		mustWork(t, err)
		ready, err := plan.preflight(snapshot, strings.NewReader(bootstrapTestCertificatePEM(ca)), nil, new(bootstrapTLSKeys))
		mustWork(t, err)
		exporter, err := newBootstrapOTLPExporters(ctx, ready)
		mustWork(t, err)
		defer func() { mustWork(t, exporter.shutdown(ctx)) }()
		mustWork(t, exportBootstrapOTLPWitness(ctx, exporter, 0))
		if hits.Load() != 1 || exporter.metrics != nil || exporter.logs != nil {
			t.Fatal("single-signal plan did not stay isolated from unselected ambient exporters")
		}
	})
}

func bootstrapOTLPWitness(path string, data []byte) bool {
	switch path {
	case "/v1/traces":
		var message tracepb.ExportTraceServiceRequest
		if proto.Unmarshal(data, &message) == nil {
			for _, resource := range message.ResourceSpans {
				for _, scope := range resource.ScopeSpans {
					for _, span := range scope.Spans {
						if span.Name == otlpReceipt {
							return true
						}
					}
				}
			}
		}
	case "/v1/metrics":
		var message metricpb.ExportMetricsServiceRequest
		if proto.Unmarshal(data, &message) == nil {
			for _, resource := range message.ResourceMetrics {
				for _, scope := range resource.ScopeMetrics {
					for _, metric := range scope.Metrics {
						if metric.Name == otlpReceipt {
							return true
						}
					}
				}
			}
		}
	case "/v1/logs":
		var message logpb.ExportLogsServiceRequest
		if proto.Unmarshal(data, &message) == nil {
			for _, resource := range message.ResourceLogs {
				for _, scope := range resource.ScopeLogs {
					for _, record := range scope.LogRecords {
						if record.GetBody().GetStringValue() == otlpReceipt {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func exportBootstrapOTLPWitness(ctx context.Context, e *bootstrapOTLPExporters, signal int) error {
	switch signal {
	case 0:
		span := tracetest.SpanStub{Name: otlpReceipt, SpanContext: oteltrace.NewSpanContext(oteltrace.SpanContextConfig{TraceID: oteltrace.TraceID{1}, SpanID: oteltrace.SpanID{1}})}
		return e.traces.ExportSpans(ctx, []sdktrace.ReadOnlySpan{span.Snapshot()})
	case 1:
		return e.metrics.Export(ctx, &metricdata.ResourceMetrics{Resource: resource.Empty(), ScopeMetrics: []metricdata.ScopeMetrics{{Metrics: []metricdata.Metrics{{
			Name: otlpReceipt, Data: metricdata.Gauge[int64]{DataPoints: []metricdata.DataPoint[int64]{{Value: 1}}},
		}}}}})
	default:
		var record sdklog.Record
		record.SetBody(attribute.StringValue(otlpReceipt))
		return e.logs.Export(ctx, []sdklog.Record{record})
	}
}
