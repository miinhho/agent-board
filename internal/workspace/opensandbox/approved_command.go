package opensandbox

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	sdk "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
	"github.com/miinhho/agent-board/internal/workspace"
)

var _ workspace.ApprovedCommandProvider = (*Provider)(nil)

var errApprovedOutputComplete = errors.New("OpenSandbox reported complete approved command output")

func (p *Provider) RunApproved(ctx context.Context, providerID string, argv []string, maxOutputBytes int) ([]byte, error) {
	transport := &commandTransport{
		base: p.connection.HTTPClient.Transport,
		// JSON can use six wire bytes per decoded byte. Allow metadata and
		// delimiters as well, but cap the entire stream including ignored events.
		frameLimit:  6*maxOutputBytes + 1024,
		streamLimit: 16*maxOutputBytes + 64*1024,
	}
	canStopAtExit := p.approvedOutputCompleteOnExit
	if canStopAtExit {
		transport.canStopAtExit = &canStopAtExit
	}
	client, err := p.approvedExecd(ctx, providerID, transport)
	if err != nil {
		return nil, err
	}

	request := sdk.RunCommandRequest{Argv: argv}
	if deadline, ok := ctx.Deadline(); ok {
		request.Timeout = max(1, time.Until(deadline).Milliseconds())
	}
	capture := commandCapture{remaining: maxOutputBytes}
	err = client.RunCommand(ctx, request, func(event sdk.StreamEvent) error {
		if err := capture.event(event); err != nil {
			return err
		}
		if canStopAtExit && capture.complete && capture.outcome == nil {
			return errApprovedOutputComplete
		}
		return nil
	})
	if transport.overflow {
		// In particular, the SDK may dispatch a pending event before reporting
		// scanner failure, or make a body-read error part of an HTTP API error.
		return nil, workspace.ErrCommandOutputOverflow
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err != nil && !errors.Is(err, errApprovedOutputComplete) {
		return nil, err
	}
	if !capture.complete {
		return nil, workspace.ErrInvalidCommandOutput
	}
	if capture.outcome != nil {
		return nil, capture.outcome
	}
	return capture.stdout, nil
}

// Use the direct, sandbox-authenticated data plane, like the ordinary workspace
// path. The low-level SDK command client lets us distinguish actual stdout from
// the high-level client's fallback that interprets unknown events as stdout.
func (p *Provider) approvedExecd(ctx context.Context, providerID string, transport *commandTransport) (*sdk.ExecdClient, error) {
	client, err := p.commandClient(ctx, providerID, transport)
	if err != nil {
		return nil, err
	}
	return waitForCommandClient(ctx, client)
}

func (p *Provider) commandClient(ctx context.Context, providerID string, transport http.RoundTripper) (*sdk.ExecdClient, error) {
	ctx, cancel := context.WithTimeout(ctx, sdk.DefaultReadyTimeoutSeconds*time.Second)
	defer cancel()
	useProxy := false
	var endpoint *sdk.Endpoint
	for {
		var err error
		endpoint, err = p.lifecycle.GetEndpoint(ctx, providerID, sdk.DefaultExecdPort, &useProxy)
		if err == nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			break
		}
		var apiErr *sdk.APIError
		if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound || apiErr.Response.Code != "KUBERNETES::POD_IP_NOT_AVAILABLE" {
			return nil, err
		}
		if err := waitForExecd(ctx); err != nil {
			return nil, err
		}
	}
	if endpoint.Endpoint == "" {
		return nil, errors.New("OpenSandbox did not return an execd endpoint")
	}
	address := p.connection.RewriteEndpointURL(endpoint.Endpoint)
	if !strings.Contains(address, "://") {
		address = p.connection.Protocol + "://" + address
	}
	base, err := url.Parse(address)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Hostname() == "" ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return nil, errors.New("invalid OpenSandbox execd endpoint")
	}
	// The lifecycle key is only for the control plane, not direct execd.
	for name := range endpoint.Headers {
		if strings.EqualFold(name, "OPEN-SANDBOX-API-KEY") {
			delete(endpoint.Headers, name)
		}
	}
	httpClient := *p.connection.HTTPClient
	httpClient.Transport = transport
	wakeRetry := false // Direct execd must not replay a command on a gateway wake response.
	return sdk.NewExecdClient(strings.TrimRight(address, "/"), "", sdk.WithHTTPClient(&httpClient),
		sdk.WithTimeout(sdk.DefaultRequestTimeout), sdk.WithHeaders(endpoint.Headers),
		sdk.WithRetry(sdk.RetryConfig{WakeRetryEnabled: &wakeRetry})), nil
}

func waitForCommandClient(ctx context.Context, client *sdk.ExecdClient) (*sdk.ExecdClient, error) {
	for {
		err := client.Ping(ctx)
		if err == nil {
			return client, nil
		}
		var apiErr *sdk.APIError
		var netErr *net.OpError
		retryable := errors.As(err, &apiErr) && apiErr.IsTransient() || errors.As(err, &netErr) ||
			errors.Is(err, io.EOF) || errors.Is(err, context.DeadlineExceeded)
		if !retryable {
			return nil, err
		}
		if err := waitForExecd(ctx); err != nil {
			return nil, err
		}
	}
}

func waitForExecd(ctx context.Context) error {
	timer := time.NewTimer(sdk.DefaultHealthCheckPollingInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type commandCapture struct {
	stdout           []byte
	remaining        int
	stdoutNeedsBreak bool
	stderrNeedsBreak bool
	complete         bool
	outcome          error
}

func (c *commandCapture) event(event sdk.StreamEvent) error {
	var data struct {
		Type     string  `json:"type"`
		Text     *string `json:"text"`
		ExitCode *int    `json:"exit_code"`
		Error    *struct {
			Name     string `json:"ename"`
			ExitCode *int   `json:"exit_code"`
		} `json:"error"`
	}
	if !utf8.ValidString(event.Data) || json.Unmarshal([]byte(event.Data), &data) != nil {
		return workspace.ErrInvalidCommandOutput
	}
	if data.Type == "ping" {
		return nil
	}
	if c.complete {
		return workspace.ErrInvalidCommandOutput
	}
	switch data.Type {
	case "init":
	case "stdout", "stderr":
		if data.Text == nil {
			return workspace.ErrInvalidCommandOutput
		}
		return c.output(*data.Text, data.Type == "stdout")
	case "execution_complete":
		if data.ExitCode == nil {
			return workspace.ErrInvalidCommandOutput
		}
		c.complete = true
		if *data.ExitCode != 0 {
			c.outcome = workspace.ErrCommandNonzeroExit
		}
	case "error":
		if data.Error == nil {
			return workspace.ErrInvalidCommandOutput
		}
		c.complete = true
		switch {
		case data.Error.Name == "CommandTimeout":
			c.outcome = workspace.ErrCommandDeadline
		case data.Error.ExitCode != nil && *data.Error.ExitCode != 0:
			c.outcome = workspace.ErrCommandNonzeroExit
		default:
			c.outcome = workspace.ErrCommandUnavailable
		}
	default:
		return workspace.ErrInvalidCommandOutput
	}
	return nil
}

func (c *commandCapture) output(text string, stdout bool) error {
	// Execd emits output as lines, dropping some line endings.
	needsBreak := &c.stderrNeedsBreak
	if stdout {
		needsBreak = &c.stdoutNeedsBreak
	}
	separator := *needsBreak
	n := len(text)
	if separator {
		n++
	}
	if n > c.remaining {
		return workspace.ErrCommandOutputOverflow
	}
	c.remaining -= n
	*needsBreak = !strings.HasSuffix(text, "\n") && !strings.HasSuffix(text, "\r")
	if stdout {
		if separator {
			c.stdout = append(c.stdout, '\n')
		}
		c.stdout = append(c.stdout, text...)
	}
	return nil
}

// Bound frames before the SDK's scanner can accumulate them. Approved commands
// also cap total wire output; ordinary commands discard output as it arrives.
var errCommandResponseLimit = errors.New("OpenSandbox command response exceeds its byte limit")

type commandTransport struct {
	base          http.RoundTripper
	frameLimit    int
	streamLimit   int
	overflow      bool
	canStopAtExit *bool
}

func (t *commandTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	stream := request.Header.Get("Accept") == "text/event-stream"
	response, err := t.base.RoundTrip(request)
	if err == nil {
		body := &commandBody{ReadCloser: response.Body, remaining: 64 * 1024}
		if stream {
			if response.StatusCode < http.StatusBadRequest {
				body.remaining = t.streamLimit
				body.frameLimit = t.frameLimit
				if t.canStopAtExit != nil {
					// Verify declared lengths and compression trailers through EOF.
					if response.ContentLength < 0 && !response.Uncompressed {
						body.canStopAtExit = t.canStopAtExit
					} else {
						*t.canStopAtExit = false
					}
				}
			}
			body.overflow = &t.overflow
		}
		response.Body = body
	}
	return response, err
}

type commandBody struct {
	io.ReadCloser
	remaining     int
	frameLimit    int
	overflow      *bool
	canStopAtExit *bool
	frameBytes    int
	lineText      bool
	rawLine       bool
	cr            bool
	endAfterCR    bool
	failed        bool
}

func (b *commandBody) Read(p []byte) (int, error) {
	if b.failed {
		return 0, errCommandResponseLimit
	}
	if b.remaining >= 0 {
		p = p[:min(len(p), b.remaining+1)]
	}
	n, err := b.ReadCloser.Read(p)
	// The SDK can dispatch buffered terminal data before reporting a read error.
	if b.canStopAtExit != nil && err != nil && err != io.EOF {
		*b.canStopAtExit = false
	}
	if (b.remaining < 0 || n <= b.remaining) && b.withinFrame(p[:n]) {
		if b.remaining >= 0 {
			b.remaining -= n
		}
		return n, err
	}
	b.failed = true
	if b.overflow != nil {
		*b.overflow = true
	}
	return 0, errCommandResponseLimit
}

func (b *commandBody) withinFrame(p []byte) bool {
	if b.frameLimit == 0 {
		return true
	}
	for _, ch := range p {
		if b.cr {
			b.cr = false
			if ch == '\n' {
				b.frameBytes++
				if b.frameBytes > b.frameLimit {
					return false
				}
				if b.endAfterCR {
					b.frameBytes = 0
				}
				continue
			}
			if b.endAfterCR {
				b.frameBytes = 0
			}
		}
		if b.frameBytes == 0 {
			b.rawLine = ch == '{' // The SDK also supports raw JSON per line.
		}
		// Raw JSON callbacks can overtake pending data: lines in the SDK.
		// Only the native raw-line prefix can authorize an early return.
		if b.canStopAtExit != nil && !b.lineText && ch != '{' && ch != '\r' && ch != '\n' {
			*b.canStopAtExit = false
		}
		b.frameBytes++
		if b.frameBytes > b.frameLimit {
			return false
		}
		switch ch {
		case '\r':
			b.cr, b.endAfterCR = true, !b.lineText || b.rawLine
			b.lineText = false
		case '\n':
			if !b.lineText || b.rawLine {
				b.frameBytes = 0
			}
			b.lineText = false
		default:
			b.lineText = true
		}
	}
	return true
}
