package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
)

func TestBootstrapOTLPExporterRetryDecisions(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   string
		signal int
		retry  bool
	}{
		{"trace retries early disconnect", "disconnect", 0, true},
		{"trace retries refused connection", "refused", 0, true},
		{"metric keeps refused connection permanent", "refused", 1, false},
		{"log keeps refused connection permanent", "refused", 2, false},
		{"trace uses collector backoff", "backoff", 0, true},
		{"trace does not retry a bad request", "bad request", 0, false},
		{"trace does not retry untrusted certificate", "wrong trust", 0, false},
		{"trace returns canceled context", "canceled", 0, false},
		{"trace returns elapsed deadline", "deadline", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			var dials, requests atomic.Int32
			arrivals := make(chan time.Time, 2)
			collector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrival := time.Now()
				attempt := requests.Add(1)
				body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
				if err != nil || !bootstrapOTLPWitness(r.URL.Path, body) || r.Header.Get("Authorization") != otlpFixtureHeader {
					t.Error("collector did not observe the intended authenticated export")
				}
				if attempt <= 2 {
					arrivals <- arrival
				}
				if attempt == 1 {
					switch tc.kind {
					case "disconnect":
						conn, _, err := http.NewResponseController(w).Hijack()
						if err != nil {
							t.Error("could not disconnect the TLS receiver before returning headers")
							return
						}
						_ = conn.Close()
						return
					case "backoff":
						w.Header().Set("Retry-After", "0001")
						w.Header().Set("X-Collector-Diagnostic", otlpFixtureHeader)
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = io.WriteString(w, otlpFixtureHeader)
						return
					case "bad request":
						w.Header().Set("Retry-After", otlpFixtureHeader)
						w.WriteHeader(http.StatusBadRequest)
						_, _ = io.WriteString(w, otlpFixtureHeader)
						return
					}
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer collector.Close()
			endpoint := collector.URL + "/v1/" + bootstrapOTLPSignalNames[tc.signal]
			transport := directhttp.NewTransport()
			roots := x509.NewCertPool()
			if tc.kind != "wrong trust" {
				roots.AddCert(collector.Certificate())
			}
			transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
			dial := transport.DialContext
			transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
				if dials.Add(1) == 1 && tc.kind == "refused" {
					// Inject the platform socket error without racing a freed port.
					return nil, &net.OpError{Op: "dial", Net: "tcp", Err: fmt.Errorf("%s: %w", otlpFixtureHeader, syscall.ECONNREFUSED)}
				}
				return dial(ctx, network, address)
			}
			client := &http.Client{Transport: bootstrapOTLPRoundTripper{
				transport: transport, endpoint: endpoint, signal: bootstrapOTLPSignalNames[tc.signal],
				headerName: "Authorization", headerValue: otlpFixtureHeader,
			}}
			// Use the same production HTTP transport with short fixture-only
			// options. The pinned exporters make the retry decisions themselves.
			const initial, maximum, elapsed = 5 * time.Millisecond, 10 * time.Millisecond, 3 * time.Second
			exporter := &bootstrapOTLPExporters{transport: transport}
			var err error
			switch tc.signal {
			case 0:
				exporter.traces, err = otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(endpoint), otlptracehttp.WithHTTPClient(client), otlptracehttp.WithRetry(otlptracehttp.RetryConfig{Enabled: true, InitialInterval: initial, MaxInterval: maximum, MaxElapsedTime: elapsed}))
			case 1:
				exporter.metrics, err = otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(endpoint), otlpmetrichttp.WithHTTPClient(client), otlpmetrichttp.WithRetry(otlpmetrichttp.RetryConfig{Enabled: true, InitialInterval: initial, MaxInterval: maximum, MaxElapsedTime: elapsed}))
			case 2:
				exporter.logs, err = otlploghttp.New(ctx, otlploghttp.WithEndpointURL(endpoint), otlploghttp.WithHTTPClient(client), otlploghttp.WithRetry(otlploghttp.RetryConfig{Enabled: true, InitialInterval: initial, MaxInterval: maximum, MaxElapsedTime: elapsed}))
			}
			mustWork(t, err)
			defer func() { mustWork(t, exporter.shutdown(ctx)) }()

			var wantContextErr error
			exportCtx := ctx
			switch tc.kind {
			case "canceled":
				var cancel context.CancelFunc
				exportCtx, cancel = context.WithCancel(ctx)
				cancel()
				wantContextErr = context.Canceled
			case "deadline":
				var cancel context.CancelFunc
				exportCtx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancel()
				wantContextErr = context.DeadlineExceeded
			}
			err = exportBootstrapOTLPWitness(exportCtx, exporter, tc.signal)
			if tc.retry {
				mustWork(t, err)
			} else if err == nil || strings.Contains(err.Error(), otlpFixtureHeader) {
				t.Fatal("export reported false success or returned original transport or collector diagnostics")
			}
			if wantContextErr != nil {
				if !errors.Is(err, wantContextErr) || dials.Load() != 0 {
					t.Fatal("export did not return the context error without dialing")
				}
				return
			}
			wantRequests, wantDials := int32(1), int32(1)
			switch tc.kind {
			case "disconnect":
				wantRequests, wantDials = 2, 2
			case "refused":
				if tc.retry {
					wantDials = 2
				} else {
					wantRequests = 0
				}
			case "wrong trust":
				wantRequests = 0
			case "backoff":
				wantRequests = 2
			}
			if requests.Load() != wantRequests || (tc.kind != "backoff" && dials.Load() != wantDials) {
				t.Fatalf("unexpected retry behavior: dials=%d, HTTP requests=%d", dials.Load(), requests.Load())
			}
			if tc.kind == "backoff" {
				first, second := <-arrivals, <-arrivals
				if second.Sub(first) < 900*time.Millisecond {
					t.Fatal("the pinned trace exporter retried before the collector's one-second delay")
				}
			}
		})
	}
}

func TestBootstrapOTLPForwardedRetryAfterIsCanonical(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		values []string
		want   string
	}{
		{"seconds", http.StatusServiceUnavailable, []string{"0001"}, "1"},
		{"legacy date", http.StatusTooManyRequests, []string{"Sunday, 06-Nov-94 08:49:37 GMT"}, "Sun, 06 Nov 1994 08:49:37 GMT"},
		{"ambiguous", http.StatusServiceUnavailable, []string{"1", "2"}, ""},
		{"text", http.StatusTooManyRequests, []string{otlpFixtureHeader}, ""},
		{"overflow", http.StatusTooManyRequests, []string{"9223372036854775808"}, ""},
		{"nonretryable", http.StatusBadRequest, []string{"1"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			collector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for _, delay := range tc.values {
					w.Header().Add("Retry-After", delay)
				}
				w.Header().Set("X-Collector-Diagnostic", otlpFixtureHeader)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, otlpFixtureHeader)
			}))
			defer collector.Close()
			endpoint := collector.URL + "/v1/traces"
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint, nil)
			mustWork(t, err)
			transport := collector.Client().Transport.(*http.Transport)
			resp, err := (bootstrapOTLPRoundTripper{transport: transport, endpoint: endpoint, signal: "traces"}).RoundTrip(req)
			mustWork(t, err)
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			mustWork(t, err)
			if resp.StatusCode != tc.status || resp.Header.Get("Retry-After") != tc.want || resp.Header.Get("X-Collector-Diagnostic") != "" || len(body) != 0 {
				t.Fatal("sanitized response lost status/backoff or exposed untrusted diagnostics")
			}
		})
	}
}
