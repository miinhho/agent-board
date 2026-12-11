package a2ahttp

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
)

// PushEnrollment validates installed provider and destination peers before any
// secret files are read. It never contains their credentials.
type PushEnrollment struct {
	relayURL, relayOrigin, path string
	pins                        map[string][sha256.Size]byte
	scopes                      map[PushScope]struct{}
}

func NewPushEnrollment(relayURL string) (*PushEnrollment, error) {
	u, err := gateway.ParseA2AEndpoint(relayURL)
	if err != nil || u.Path == "" || u.RawPath != "" {
		return nil, gateway.ErrInvalid
	}
	origin, ok := pushOrigin(u)
	if !ok {
		return nil, gateway.ErrInvalid
	}
	return &PushEnrollment{relayURL: relayURL, relayOrigin: origin, path: u.Path, pins: make(map[string][sha256.Size]byte), scopes: make(map[PushScope]struct{})}, nil
}

func (e *PushEnrollment) Path() string { return e.path }

func (e *PushEnrollment) Add(scope PushScope, providerLeaf, destinationLeaf [sha256.Size]byte) error {
	if _, duplicate := e.scopes[scope]; duplicate {
		return gateway.ErrInvalid
	}
	upstream, destination, err := scope.endpoints(e.relayURL)
	if err != nil {
		return err
	}
	providerOrigin, providerOK := pushOrigin(upstream)
	destinationOrigin, destinationOK := pushOrigin(destination)
	if !providerOK || !destinationOK || (destinationOrigin == e.relayOrigin && destination.Path == e.path) ||
		(providerOrigin == destinationOrigin && providerLeaf != destinationLeaf) {
		return gateway.ErrInvalid
	}
	if existing, ok := e.pins[providerOrigin]; ok && existing != providerLeaf {
		return gateway.ErrInvalid
	}
	if existing, ok := e.pins[destinationOrigin]; ok && existing != destinationLeaf {
		return gateway.ErrInvalid
	}
	e.pins[providerOrigin], e.pins[destinationOrigin] = providerLeaf, destinationLeaf
	e.scopes[scope] = struct{}{}
	return nil
}

func pushOrigin(u *url.URL) (string, bool) {
	if u.Scheme != "https" || u.User != nil {
		return "", false
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if ip, err := netip.ParseAddr(host); err == nil && ip.Zone() == "" {
		host = ip.String()
	} else if host == "" || strings.IndexFunc(host, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '.' && r != '-'
	}) >= 0 {
		return "", false
	}
	port := u.Port()
	if port == "" {
		port = "443"
	} else if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 || strconv.FormatUint(n, 10) != port {
		return "", false
	}
	return net.JoinHostPort(host, port), true
}

// PushTransport isolates connection pools by pinned origin. Ordinary TLS chain
// and hostname verification still run before the leaf pin check.
type PushTransport struct{ peers map[string]*http.Transport }

func (e *PushEnrollment) Transport(roots *x509.CertPool) *PushTransport {
	peers := make(map[string]*http.Transport, len(e.pins))
	for origin, pin := range e.pins {
		transport := directhttp.NewTransport()
		transport.TLSClientConfig = &tls.Config{
			RootCAs: roots, MinVersion: tls.VersionTLS12,
			VerifyConnection: func(state tls.ConnectionState) error {
				if len(state.PeerCertificates) == 0 || sha256.Sum256(state.PeerCertificates[0].Raw) != pin {
					return errors.New("push peer leaf does not match enrollment")
				}
				return nil
			},
		}
		peers[origin] = transport
	}
	return &PushTransport{peers: peers}
}

func (p *PushTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	origin, ok := pushOrigin(req.URL)
	if transport := p.peers[origin]; ok && transport != nil {
		return transport.RoundTrip(req)
	}
	if req.Body != nil {
		_ = req.Body.Close()
	}
	return nil, gateway.ErrUpstream
}

func (p *PushTransport) CloseIdleConnections() {
	if p != nil {
		for _, transport := range p.peers {
			transport.CloseIdleConnections()
		}
	}
}
