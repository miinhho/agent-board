package manifest

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/internal/input"
)

type bootstrapOTLPManifest struct {
	Origin           string            `json:"origin"`
	Signals          []string          `json:"signals"`
	CA               string            `json:"ca"`
	HeaderFile       *string           `json:"header_file"`
	ClientTLS        *bootstrapKeyPair `json:"client_tls"`
	TraceSampleRatio *float64          `json:"trace_sample_ratio"`

	serverName string
	signals    config.OTLPSignals
}

func (m *bootstrapOTLPManifest) validate(dir string) error {
	host, ok := bootstrapHTTPSOrigin(m.Origin)
	signals := config.ParseOTLPSignals(m.Signals)
	if !ok || signals == 0 || !validBootstrapFilePath(m.CA) {
		return fmt.Errorf("%w: telemetry requires an HTTPS origin, distinct signals and CA", errBootstrapManifest)
	}
	if ratio := m.TraceSampleRatio; ratio != nil && (math.IsNaN(*ratio) || *ratio < 0 || *ratio > 1 || signals&1 == 0) {
		return fmt.Errorf("%w: telemetry.trace_sample_ratio requires traces and a value in [0,1]", errBootstrapManifest)
	}
	if m.HeaderFile != nil && !resolveBootstrapFile(dir, m.HeaderFile) {
		return fmt.Errorf("%w: telemetry.header_file", errBootstrapManifest)
	}
	if m.ClientTLS != nil && !m.ClientTLS.plan(dir) {
		return fmt.Errorf("%w: telemetry.client_tls", errBootstrapManifest)
	}
	m.serverName, m.signals = host, signals
	m.CA = input.ResolvePath(dir, m.CA)
	return nil
}

type bootstrapOTLPDestination struct {
	Origin  string   `json:"origin"`
	Signals []string `json:"signals"`
}

func (m *bootstrapOTLPManifest) matches(destination bootstrapOTLPDestination) bool {
	return destination.Origin == m.Origin && config.ParseOTLPSignals(destination.Signals) == m.signals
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

func (m *bootstrapOTLPManifest) preflight(keys *bootstrapTLSKeys) (*config.OTLPReady, error) {
	roots, err := bootstrapRoots(m.CA)
	if err != nil {
		return nil, fmt.Errorf("CA: %w", err)
	}
	ready := config.OTLPReady{
		Signals: m.signals, TraceSampleRatio: m.TraceSampleRatio,
		TLS: &tls.Config{RootCAs: roots, ServerName: m.serverName, MinVersion: tls.VersionTLS12},
	}
	for i := range ready.Endpoints {
		if m.signals&(1<<i) != 0 {
			ready.Endpoints[i] = m.Origin + "/v1/" + config.OTLPSignalName(i)
		}
	}
	if m.HeaderFile != nil {
		name, value, err := m.header()
		if err != nil {
			return nil, fmt.Errorf("header: %w", err)
		}
		ready.HeaderName, ready.HeaderValue = name, value
	}
	if m.ClientTLS != nil {
		cert, err := m.clientCertificate()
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

func (m *bootstrapOTLPManifest) header() (string, string, error) {
	payload, err := readFile(*m.HeaderFile, maxCredentialBytes)
	if err != nil {
		return "", "", err
	}
	defer clear(payload)
	var header bootstrapOTLPHeader
	if !decodeJSON(payload, &header) || !validBootstrapOTLPHeader(header) {
		return "", "", errors.New("invalid OTLP header payload")
	}
	if !m.matches(header.Destination) {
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

func (m *bootstrapOTLPManifest) clientCertificate() (tls.Certificate, error) {
	payload, err := readFile(m.ClientTLS.KeyFile, maxCredentialBytes)
	if err != nil {
		return tls.Certificate{}, err
	}
	defer clear(payload)
	var key bootstrapOTLPClientKey
	valid := decodeJSON(payload, &key)
	defer clear(key.KeyPEM)
	if !valid || len(key.KeyPEM) == 0 {
		return tls.Certificate{}, errors.New("invalid OTLP client key payload")
	}
	if !m.matches(key.Destination) {
		return tls.Certificate{}, errors.New("OTLP client key destination does not match configured origin and signals")
	}
	return bootstrapCertificateWithKey(m.ClientTLS.Cert, key.KeyPEM, x509.ExtKeyUsageClientAuth)
}
