package opensandbox

import (
	"errors"
	"net/http"
	"net/netip"
	"net/url"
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

// The SDK shares this transport across lifecycle and execd clients. Check the
// actual request URL, including any scheme or host selected by the SDK.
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
