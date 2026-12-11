package app

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

type bootstrapPushManifest struct {
	RelayURL     string                     `json:"relay_url"`
	Destinations []bootstrapPushDestination `json:"destinations"`
}

type bootstrapPushScope struct {
	Namespace  string `json:"namespace"`
	Capability string `json:"capability"`
	Upstream   string `json:"upstream"`
	URL        string `json:"url"`
}

type bootstrapPushDestination struct {
	Scope           bootstrapPushScope `json:"scope"`
	ProviderLeaf    string             `json:"provider_leaf_sha256"`
	DestinationLeaf string             `json:"destination_leaf_sha256"`
	BearerRef       vault.Ref          `json:"bearer_ref"`
}

type bootstrapPushSecret struct {
	Scope  bootstrapPushScope `json:"scope"`
	Bearer string             `json:"bearer"`
}

type bootstrapPushPlan struct {
	manifest *bootstrapPushManifest
	pins     map[string][sha256.Size]byte
}

type bootstrapPushReady struct {
	policy a2ahttp.PushPolicy
	pins   map[string][sha256.Size]byte
}

func (bootstrapPushReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted A2A push settings]")
}

func (m *bootstrapPushManifest) plan(routes map[string]a2aRoute, occupied map[string]struct{}) (*bootstrapPushPlan, error) {
	invalid := fmt.Errorf("%w: invalid gateway.a2a_push policy", errBootstrapManifest)
	relay, relayOrigin, ok := bootstrapPushURL(m.RelayURL)
	if !ok || !validRoute(relay.Path) || relay.RawPath != "" || relay.RawQuery != "" || len(m.Destinations) == 0 {
		return nil, invalid
	}
	if _, collision := occupied[relay.Path]; collision {
		return nil, invalid
	}
	occupied[relay.Path] = struct{}{}
	type mount struct{ namespace, capability string }
	mounted := make(map[mount]struct{}, len(routes))
	for _, route := range routes {
		mounted[mount{route.Namespace, route.CapabilityID}] = struct{}{}
	}
	pins := make(map[string][sha256.Size]byte)
	addPin := func(origin, raw string) bool {
		var pin [sha256.Size]byte
		if !decodeBootstrapDigest(raw, &pin) {
			return false
		}
		if current, exists := pins[origin]; exists && current != pin {
			return false
		}
		pins[origin] = pin
		return true
	}
	seen := make(map[bootstrapPushScope]struct{}, len(m.Destinations))
	for _, d := range m.Destinations {
		_, provider, providerOK := bootstrapPushURL(d.Scope.Upstream)
		dest, destination, destinationOK := bootstrapPushURL(d.Scope.URL)
		_, duplicate := seen[d.Scope]
		_, served := mounted[mount{d.Scope.Namespace, d.Scope.Capability}]
		if !served || duplicate || !providerOK || !destinationOK ||
			(destination == relayOrigin && dest.Path == relay.Path) ||
			!validBootstrapRef(d.BearerRef, vault.GatewayPushBearer) ||
			!addPin(provider, d.ProviderLeaf) || !addPin(destination, d.DestinationLeaf) {
			return nil, invalid
		}
		seen[d.Scope] = struct{}{}
	}
	return &bootstrapPushPlan{manifest: m, pins: pins}, nil
}

func bootstrapPushURL(raw string) (*url.URL, string, bool) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || gateway.ValidateA2AHTTPS(raw) != nil {
		return nil, "", false
	}
	origin, ok := bootstrapPushOrigin(u)
	return u, origin, ok
}

func bootstrapPushOrigin(u *url.URL) (string, bool) {
	if u.Scheme != "https" || u.User != nil {
		return "", false
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if ip, err := netip.ParseAddr(host); err == nil && ip.Zone() == "" {
		host = ip.String()
	} else if host == "" || strings.IndexFunc(host, func(r rune) bool {
		return !bootstrapASCIIAlphanumeric(r) && r != '.' && r != '-'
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

func (p *bootstrapPushPlan) preflight(snapshot bootstrapSecretResolver) (*bootstrapPushReady, error) {
	policy := a2ahttp.PushPolicy{
		RelayURL:     p.manifest.RelayURL,
		Destinations: make([]a2ahttp.PushDestination, 0, len(p.manifest.Destinations)),
	}
	for _, d := range p.manifest.Destinations {
		payload, err := snapshot.Resolve(d.BearerRef)
		if err != nil {
			return nil, err
		}
		var secret bootstrapPushSecret
		valid := decodeBootstrapJSON(payload, &secret)
		clear(payload)
		if !valid || secret.Scope != d.Scope {
			return nil, errors.New("push bearer scope does not match the configured destination")
		}
		policy.Destinations = append(policy.Destinations, a2ahttp.PushDestination{
			Namespace: d.Scope.Namespace, Capability: d.Scope.Capability, Upstream: d.Scope.Upstream, URL: d.Scope.URL, Bearer: secret.Bearer,
		})
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	return &bootstrapPushReady{policy: policy, pins: p.pins}, nil
}

// Separate pools prevent a connection authenticated for one origin from serving another.
type pushPeerTransports map[string]*http.Transport

func newPushPeerTransports(roots *x509.CertPool, pins map[string][sha256.Size]byte) pushPeerTransports {
	peers := make(pushPeerTransports, len(pins))
	for origin, pin := range pins {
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
	return peers
}

func (p pushPeerTransports) RoundTrip(req *http.Request) (*http.Response, error) {
	origin, ok := bootstrapPushOrigin(req.URL)
	if transport := p[origin]; ok && transport != nil {
		return transport.RoundTrip(req)
	}
	if req.Body != nil {
		_ = req.Body.Close()
	}
	return nil, gateway.ErrUpstream
}

func (p pushPeerTransports) close() {
	for _, transport := range p {
		transport.CloseIdleConnections()
	}
}

func (r *bootstrapPushReady) relay(svc *gateway.Service, admission *gatewayAdmission, transport pushPeerTransports) (*a2ahttp.PushRelay, error) {
	if admission.pushCredential == nil {
		return nil, gateway.ErrAuthorityUnavailable
	}
	return a2ahttp.NewInstalledPushRelay(svc, r.policy, transport, admission.checkPushCredential)
}
