package otlphttp

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	logpb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	metricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
)

// Bind limits the credential to a single signal endpoint and redacts collector diagnostics.
func Bind(base *http.Transport, endpoint, signal, headerName, headerValue string) http.RoundTripper {
	return boundTransport{base, endpoint, signal, headerName, headerValue}
}

const MaxResponseBytes = 64 << 10

var (
	errResponse  = errors.New("invalid OTLP collector response")
	errTransport = errors.New("OTLP collector transport failed")
)

type boundTransport struct {
	transport               *http.Transport
	endpoint, signal        string
	headerName, headerValue string
}

func (boundTransport) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted OTLP transport]")
}

func (t boundTransport) RoundTrip(req *http.Request) (*http.Response, error) {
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
		return nil, transportError(err)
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
			if delay := retryAfter(resp.Header.Values("Retry-After")); delay != "" {
				clean.Header = http.Header{"Retry-After": {delay}}
			}
		}
		return clean, nil
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil || len(data) > MaxResponseBytes {
		return nil, errResponse
	}
	if len(data) == 0 {
		return clean, nil
	}
	contentType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || contentType != "application/x-protobuf" {
		return nil, errResponse
	}
	data, err = partialSuccess(t.signal, data)
	if err != nil {
		return nil, err
	}
	clean.Header = http.Header{"Content-Type": {"application/x-protobuf"}}
	clean.ContentLength = int64(len(data))
	clean.Body = io.NopCloser(bytes.NewReader(data))
	return clean, nil
}

type redactedNetworkError struct {
	timeout, temporary bool
}

func (e redactedNetworkError) Error() string   { return errTransport.Error() }
func (e redactedNetworkError) Timeout() bool   { return e.timeout }
func (e redactedNetworkError) Temporary() bool { return e.temporary }

func transportError(err error) error {
	for _, sentinel := range [...]error{context.Canceled, context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF} {
		if errors.Is(err, sentinel) {
			return sentinel
		}
	}
	if network, ok := errors.AsType[net.Error](err); ok {
		timeout, temporary := network.Timeout(), network.Temporary() //nolint:staticcheck // Required by the pinned metric and log exporters.
		if timeout || temporary {
			return redactedNetworkError{timeout: timeout, temporary: temporary}
		}
	}
	// Trace also retries direct dial/read/write failures, unlike metrics and
	// logs. Preserve the operation class without its address or original cause.
	if op, ok := errors.AsType[*net.OpError](err); ok && (op.Op == "dial" || op.Op == "read" || op.Op == "write") {
		if _, invalidAddress := errors.AsType[*net.AddrError](err); !invalidAddress {
			if _, dnsFailure := errors.AsType[*net.DNSError](err); !dnsFailure {
				return &net.OpError{Op: op.Op, Net: "tcp", Err: errTransport}
			}
		}
	}
	return errTransport
}

func retryAfter(values []string) string {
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

func partialSuccess(signal string, data []byte) ([]byte, error) {
	decode := proto.UnmarshalOptions{DiscardUnknown: true}
	const notice = "collector reported partial success"
	var message proto.Message
	switch signal {
	case "traces":
		var response tracepb.ExportTraceServiceResponse
		if err := decode.Unmarshal(data, &response); err != nil {
			return nil, errResponse
		}
		if partial := response.PartialSuccess; partial != nil && partial.ErrorMessage != "" {
			partial.ErrorMessage = notice
		}
		message = &response
	case "metrics":
		var response metricpb.ExportMetricsServiceResponse
		if err := decode.Unmarshal(data, &response); err != nil {
			return nil, errResponse
		}
		if partial := response.PartialSuccess; partial != nil && partial.ErrorMessage != "" {
			partial.ErrorMessage = notice
		}
		message = &response
	case "logs":
		var response logpb.ExportLogsServiceResponse
		if err := decode.Unmarshal(data, &response); err != nil {
			return nil, errResponse
		}
		if partial := response.PartialSuccess; partial != nil && partial.ErrorMessage != "" {
			partial.ErrorMessage = notice
		}
		message = &response
	default:
		return nil, errResponse
	}
	clean, err := proto.Marshal(message)
	if err != nil {
		return nil, errResponse
	}
	return clean, nil
}
