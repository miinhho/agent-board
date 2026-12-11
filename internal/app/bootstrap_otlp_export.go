package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/trace"
	logpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

const bootstrapOTLPResponseLimit = 64 << 10

var (
	errBootstrapOTLPResponse  = errors.New("invalid OTLP collector response")
	errBootstrapOTLPTransport = errors.New("OTLP collector transport failed")
)

type bootstrapOTLPExporters struct {
	traces    trace.SpanExporter
	metrics   metric.Exporter
	logs      sdklog.Exporter
	transport *http.Transport
}

func newBootstrapOTLPExporters(ctx context.Context, ready *bootstrapOTLPReady) (*bootstrapOTLPExporters, error) {
	if ready == nil {
		return nil, nil
	}
	if err := ready.signals.rejectAmbient(); err != nil {
		return nil, err
	}
	transport := directhttp.NewTransport()
	transport.TLSClientConfig = ready.tls.Clone()
	out := &bootstrapOTLPExporters{transport: transport}
	for i, endpoint := range ready.endpoints {
		if endpoint == "" {
			continue
		}
		signal := bootstrapOTLPSignalNames[i]
		client := &http.Client{
			Transport: bootstrapOTLPRoundTripper{
				transport: transport, endpoint: endpoint, signal: signal,
				headerName: ready.headerName, headerValue: ready.headerValue,
			},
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

type bootstrapOTLPRoundTripper struct {
	transport               *http.Transport
	endpoint, signal        string
	headerName, headerValue string
}

func (bootstrapOTLPRoundTripper) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted OTLP transport]")
}

func (t bootstrapOTLPRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPost || req.URL.String() != t.endpoint || (req.Host != "" && req.Host != req.URL.Host) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errors.New("OTLP request does not match configured signal endpoint")
	}
	if t.headerName != "" {
		req = req.Clone(req.Context())
		req.Header.Set(t.headerName, t.headerValue)
	}
	resp, err := t.transport.RoundTrip(req)
	if err != nil {
		if ctxErr := req.Context().Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, cleanBootstrapOTLPTransportError(err)
	}
	defer func() { _ = resp.Body.Close() }()

	// The SDK reports response text, including partial-success messages, to
	// callers and instrumentation. Never give it collector-supplied text.
	status := resp.StatusCode
	clean := &http.Response{StatusCode: status, Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), Body: http.NoBody}
	if status < 200 || status >= 300 {
		// Keep only metadata the pinned SDK needs for retry decisions.
		switch status {
		case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			if delay := cleanBootstrapOTLPRetryAfter(resp.Header.Values("Retry-After")); delay != "" {
				clean.Header = http.Header{"Retry-After": {delay}}
			}
		}
		return clean, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, bootstrapOTLPResponseLimit+1))
	if err != nil || len(data) > bootstrapOTLPResponseLimit {
		return nil, errBootstrapOTLPResponse
	}
	if len(data) == 0 {
		return clean, nil
	}
	contentType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || contentType != "application/x-protobuf" {
		return nil, errBootstrapOTLPResponse
	}
	data, err = cleanBootstrapOTLPPartialSuccess(t.signal, data)
	if err != nil {
		return nil, err
	}
	clean.Header = http.Header{"Content-Type": {"application/x-protobuf"}}
	clean.ContentLength = int64(len(data))
	clean.Body = io.NopCloser(bytes.NewReader(data))
	return clean, nil
}

type bootstrapOTLPNetError struct {
	timeout, temporary bool
}

func (e bootstrapOTLPNetError) Error() string   { return errBootstrapOTLPTransport.Error() }
func (e bootstrapOTLPNetError) Timeout() bool   { return e.timeout }
func (e bootstrapOTLPNetError) Temporary() bool { return e.temporary }

func cleanBootstrapOTLPTransportError(err error) error {
	for _, sentinel := range [...]error{context.Canceled, context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF} {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	if network, ok := errors.AsType[net.Error](err); ok {
		timeout, temporary := network.Timeout(), network.Temporary() //nolint:staticcheck // Required by the pinned metric and log exporters.
		if timeout || temporary {
			return bootstrapOTLPNetError{timeout: timeout, temporary: temporary}
		}
	}
	// Trace also retries direct dial/read/write failures, unlike metrics and
	// logs. Preserve the operation class without its address or original cause.
	if op, ok := errors.AsType[*net.OpError](err); ok && (op.Op == "dial" || op.Op == "read" || op.Op == "write") {
		if _, invalidAddress := errors.AsType[*net.AddrError](err); !invalidAddress {
			if _, dnsFailure := errors.AsType[*net.DNSError](err); !dnsFailure {
				return &net.OpError{Op: op.Op, Net: "tcp", Err: errBootstrapOTLPTransport}
			}
		}
	}
	return errBootstrapOTLPTransport
}

func cleanBootstrapOTLPRetryAfter(values []string) string {
	if len(values) != 1 {
		return ""
	}
	if seconds, err := strconv.ParseUint(values[0], 10, 63); err == nil {
		// The pinned exporters clamp delays that exceed time.Duration.
		return strconv.FormatUint(seconds, 10)
	}
	if date, err := http.ParseTime(values[0]); err == nil {
		return date.UTC().Format(http.TimeFormat)
	}
	return ""
}

func cleanBootstrapOTLPPartialSuccess(signal string, data []byte) ([]byte, error) {
	decode := proto.UnmarshalOptions{DiscardUnknown: true}
	const notice = "collector reported partial success"
	var message proto.Message
	switch signal {
	case "traces":
		var response tracepb.ExportTraceServiceResponse
		if err := decode.Unmarshal(data, &response); err != nil {
			return nil, errBootstrapOTLPResponse
		}
		if partial := response.PartialSuccess; partial != nil && partial.ErrorMessage != "" {
			partial.ErrorMessage = notice
		}
		message = &response
	case "metrics":
		var response metricpb.ExportMetricsServiceResponse
		if err := decode.Unmarshal(data, &response); err != nil {
			return nil, errBootstrapOTLPResponse
		}
		if partial := response.PartialSuccess; partial != nil && partial.ErrorMessage != "" {
			partial.ErrorMessage = notice
		}
		message = &response
	case "logs":
		var response logpb.ExportLogsServiceResponse
		if err := decode.Unmarshal(data, &response); err != nil {
			return nil, errBootstrapOTLPResponse
		}
		if partial := response.PartialSuccess; partial != nil && partial.ErrorMessage != "" {
			partial.ErrorMessage = notice
		}
		message = &response
	default:
		return nil, errBootstrapOTLPResponse
	}
	clean, err := proto.Marshal(message)
	if err != nil {
		return nil, errBootstrapOTLPResponse
	}
	return clean, nil
}
