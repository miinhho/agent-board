package config

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
)

var bootstrapOTLPSignalNames = [...]string{"traces", "metrics", "logs"}

// OTLPSignalName is the wire path suffix for an explicit OTLP signal index.
func OTLPSignalName(index int) string { return bootstrapOTLPSignalNames[index] }

// OTLPSignals identifies the explicitly selected exporter protocols.
type OTLPSignals uint8

// ParseOTLPSignals maps distinct supported names to a set, or zero on invalid input.
func ParseOTLPSignals(names []string) OTLPSignals {
	var chosen OTLPSignals
	for _, name := range names {
		var flag OTLPSignals
		for i, supported := range bootstrapOTLPSignalNames {
			if name == supported {
				flag = 1 << i
				break
			}
		}
		if flag == 0 || chosen&flag != 0 {
			return 0
		}
		chosen |= flag
	}
	return chosen
}

// The pinned HTTP exporters can read environment-backed client keys and CAs
// before options are applied. Check names only, and repeat this guard at the
// constructor boundary when activating the prepared exporters.
func (signals OTLPSignals) RejectAmbient() error {
	const prefix = "OTEL_EXPORTER_OTLP_"
	check := func(scope string) error {
		for _, setting := range [...]string{"ENDPOINT", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY", "HEADERS", "INSECURE", "COMPRESSION", "PROTOCOL", "TIMEOUT"} {
			name := prefix + scope + setting
			if _, exists := os.LookupEnv(name); exists {
				return fmt.Errorf("telemetry: ambient %s is not allowed with explicit OTLP configuration", name)
			}
		}
		return nil
	}
	if err := check(""); err != nil {
		return err
	}
	for i, signal := range bootstrapOTLPSignalNames {
		if signals&(1<<i) != 0 {
			if err := check(strings.ToUpper(signal) + "_"); err != nil {
				return err
			}
			if signal == "metrics" {
				for _, suffix := range [...]string{"METRICS_TEMPORALITY_PREFERENCE", "METRICS_DEFAULT_HISTOGRAM_AGGREGATION"} {
					if _, exists := os.LookupEnv(prefix + suffix); exists {
						return fmt.Errorf("telemetry: ambient %s is not allowed with explicit OTLP configuration", prefix+suffix)
					}
				}
			}
		}
	}
	return nil
}

type bootstrapOTLPManifest struct {
	Origin           string            `json:"origin"`
	Signals          []string          `json:"signals"`
	CA               string            `json:"ca"`
	HeaderFile       *string           `json:"header_file"`
	ClientTLS        *bootstrapKeyPair `json:"client_tls"`
	TraceSampleRatio *float64          `json:"trace_sample_ratio"`
}

type bootstrapOTLPPlan struct {
	origin, serverName, ca string
	signals                OTLPSignals
	headerFile             *string
	clientTLS              *bootstrapKeyPair
	traceSampleRatio       *float64
}

// OTLPReady carries validated explicit exporter settings to application startup.
type OTLPReady struct {
	Endpoints               [len(bootstrapOTLPSignalNames)]string
	Signals                 OTLPSignals
	HeaderName, HeaderValue string
	TLS                     *tls.Config
	TraceSampleRatio        *float64
}

func (OTLPReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted OTLP settings]")
}

func (m *bootstrapOTLPManifest) plan(dir string) (*bootstrapOTLPPlan, error) {
	host, ok := bootstrapHTTPSOrigin(m.Origin)
	signals := ParseOTLPSignals(m.Signals)
	if !ok || signals == 0 || !validBootstrapFilePath(m.CA) {
		return nil, fmt.Errorf("%w: telemetry requires an HTTPS origin, distinct signals and CA", errBootstrapManifest)
	}
	if ratio := m.TraceSampleRatio; ratio != nil && (math.IsNaN(*ratio) || *ratio < 0 || *ratio > 1 || signals&1 == 0) {
		return nil, fmt.Errorf("%w: telemetry.trace_sample_ratio requires traces and a value in [0,1]", errBootstrapManifest)
	}
	if m.HeaderFile != nil && !resolveBootstrapFile(dir, m.HeaderFile) {
		return nil, fmt.Errorf("%w: telemetry.header_file", errBootstrapManifest)
	}
	if m.ClientTLS != nil && !m.ClientTLS.plan(dir) {
		return nil, fmt.Errorf("%w: telemetry.client_tls", errBootstrapManifest)
	}
	return &bootstrapOTLPPlan{
		origin: m.Origin, serverName: host, ca: resolvePath(dir, m.CA), signals: signals,
		headerFile: m.HeaderFile, clientTLS: m.ClientTLS, traceSampleRatio: m.TraceSampleRatio,
	}, nil
}

type bootstrapOTLPDestination struct {
	Origin  string   `json:"origin"`
	Signals []string `json:"signals"`
}

func (p *bootstrapOTLPPlan) matches(destination bootstrapOTLPDestination) bool {
	return destination.Origin == p.origin && ParseOTLPSignals(destination.Signals) == p.signals
}

type bootstrapOTLPHeader struct {
	Destination bootstrapOTLPDestination `json:"destination"`
	Name        string                   `json:"name"`
	Value       string                   `json:"value"`
}

type bootstrapOTLPClientKey struct {
	Destination bootstrapOTLPDestination `json:"destination"`
	KeyPEM      []byte                   `json:"key_pem"`
}

func (p *bootstrapOTLPPlan) preflight(keys *bootstrapTLSKeys) (*OTLPReady, error) {
	roots, err := bootstrapRoots(p.ca)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	ready := OTLPReady{
		Signals: p.signals, TraceSampleRatio: p.traceSampleRatio,
		TLS: &tls.Config{RootCAs: roots, ServerName: p.serverName, MinVersion: tls.VersionTLS12},
	}
	for i, signal := range bootstrapOTLPSignalNames {
		if p.signals&(1<<i) != 0 {
			ready.Endpoints[i] = p.origin + "/v1/" + signal
		}
	}
	if p.headerFile != nil {
		name, value, err := p.header()
		if err != nil {
			return nil, fmt.Errorf("header: %w", err)
		}
		ready.HeaderName, ready.HeaderValue = name, value
	}
	if p.clientTLS != nil {
		cert, err := p.clientCertificate()
		if err != nil {
			return nil, fmt.Errorf("client TLS: %w", err)
		}
		if err := keys.add(cert.Leaf); err != nil {
			return nil, fmt.Errorf("client TLS: %w", err)
		}
		ready.TLS.Certificates = []tls.Certificate{cert}
	}
	return &ready, nil
}

func (p *bootstrapOTLPPlan) header() (string, string, error) {
	payload, err := ReadFile(*p.headerFile, maxCredentialBytes)
	if err != nil {
		return "", "", err
	}
	defer clear(payload)
	var header bootstrapOTLPHeader
	if !DecodeDeploymentJSON(payload, &header) || !validBootstrapOTLPHeader(header) {
		return "", "", errors.New("invalid OTLP header payload")
	}
	if !p.matches(header.Destination) {
		return "", "", errors.New("OTLP header destination does not match configured origin and signals")
	}
	return header.Name, header.Value, nil
}

func validBootstrapOTLPHeader(header bootstrapOTLPHeader) bool {
	switch strings.ToLower(header.Name) {
	case "", "host", "connection", "proxy-connection", "proxy-authorization", "content-length", "transfer-encoding", "trailer", "te", "upgrade", "expect", "content-type", "content-encoding", "accept-encoding":
		return false
	}
	return strings.IndexFunc(header.Name, func(r rune) bool {
		return !bootstrapASCIIAlphanumeric(r) && !strings.ContainsRune("!#$%&'*+-.^_`|~", r)
	}) < 0 && header.Value != "" && strings.TrimSpace(header.Value) == header.Value && strings.IndexFunc(header.Value, func(r rune) bool {
		return r < ' ' || r > '~'
	}) < 0
}

func (p *bootstrapOTLPPlan) clientCertificate() (tls.Certificate, error) {
	payload, err := ReadFile(p.clientTLS.KeyFile, maxCredentialBytes)
	if err != nil {
		return tls.Certificate{}, err
	}
	defer clear(payload)
	var key bootstrapOTLPClientKey
	valid := DecodeDeploymentJSON(payload, &key)
	defer clear(key.KeyPEM)
	if !valid || len(key.KeyPEM) == 0 {
		return tls.Certificate{}, errors.New("invalid OTLP client key payload")
	}
	if !p.matches(key.Destination) {
		return tls.Certificate{}, errors.New("OTLP client key destination does not match configured origin and signals")
	}
	return bootstrapCertificateWithKey(p.clientTLS.Cert, key.KeyPEM, x509.ExtKeyUsageClientAuth)
}
