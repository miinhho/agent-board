package opensandbox

import (
	"crypto/x509"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"time"

	sdk "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
)

var errHTTPSRequired = errors.New("OpenSandbox requires HTTPS; HTTP is allowed only for literal loopback addresses with explicit opt-in")

func checkTransportURL(target *url.URL, allowLoopbackHTTP bool) error {
	if target.Scheme == "https" {
		return nil
	}
	if target.Scheme == "http" && allowLoopbackHTTP {
		if addr, err := netip.ParseAddr(target.Hostname()); err == nil && addr.IsLoopback() {
			return nil
		}
	}
	return errHTTPSRequired
}

func newHTTPClient(allowLoopbackHTTP bool, roots *x509.CertPool, serverName string) *http.Client {
	transport := sdk.DefaultTransport()
	transport.Proxy = nil
	if roots != nil {
		transport.TLSClientConfig.RootCAs = roots.Clone()
		transport.TLSClientConfig.ServerName = serverName
	}
	stream := transport.Clone()
	stream.DisableKeepAlives = true
	stream.ResponseHeaderTimeout = 30 * time.Second
	return &http.Client{
		Transport: &secureTransport{transport: transport, stream: stream, allowLoopbackHTTP: allowLoopbackHTTP},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// Do not follow redirects that could resend a mutation or credentials.
			return errors.New("OpenSandbox redirects are not allowed")
		},
	}
}

// Check the actual request URL, including any scheme or host selected by the SDK.
type secureTransport struct {
	transport         *http.Transport
	stream            *http.Transport
	allowLoopbackHTTP bool
}

func (t *secureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := checkTransportURL(req.URL, t.allowLoopbackHTTP); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	// The SDK cannot clone a wrapped transport for SSE, so preserve its
	// dedicated non-pooled stream transport here.
	if req.Header.Get("Accept") == "text/event-stream" {
		return t.stream.RoundTrip(req)
	}
	return t.transport.RoundTrip(req)
}

func (t *secureTransport) CloseIdleConnections() {
	t.transport.CloseIdleConnections()
}
