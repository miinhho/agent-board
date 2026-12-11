package app

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"

	"github.com/miinhho/agent-board/internal/app/config"
)

func validateBootstrapListenerSet(root *bootstrapTLSListener, listeners ...*bootstrapTLSListener) error {
	for i, listener := range listeners {
		if listener == nil {
			continue
		}
		if config.ListenConflict(listener.GRPC, root.GRPC) || listener.TLS.KeyFile == root.TLS.KeyFile {
			return fmt.Errorf("%w: role listeners require distinct addresses and TLS keys", errBootstrapManifest)
		}
		for _, other := range listeners[:i] {
			if other != nil && (config.ListenConflict(listener.GRPC, other.GRPC) || listener.TLS.KeyFile == other.TLS.KeyFile) {
				return fmt.Errorf("%w: role listeners require distinct addresses and TLS keys", errBootstrapManifest)
			}
		}
	}
	return nil
}

type bootstrapTLSListener struct {
	GRPC string           `json:"grpc"`
	TLS  bootstrapKeyPair `json:"tls"`
}

func (l *bootstrapTLSListener) plan(dir string) bool {
	return config.ValidateListen(l.GRPC, true) == nil && l.TLS.plan(dir)
}

type bootstrapListenerReady struct {
	address string
	tls     *tls.Config
}

func (l *bootstrapTLSListener) preflight(keys *bootstrapTLSKeys) (bootstrapListenerReady, error) {
	cert, err := bootstrapCertificate(l.TLS, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return bootstrapListenerReady{}, err
	}
	if err := keys.add(cert.Leaf); err != nil {
		return bootstrapListenerReady{}, err
	}
	return bootstrapListenerReady{address: l.GRPC, tls: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}}, nil
}

type bootstrapDecisionManifest struct {
	GRPC       string           `json:"grpc"`
	TLS        bootstrapKeyPair `json:"tls"`
	ClientCA   string           `json:"client_ca"`
	ClientCert string           `json:"client_cert"`
}

type bootstrapDecisionPlan struct {
	listener             bootstrapTLSListener
	clientCA, clientCert string
}

type bootstrapDecisionReady struct {
	bootstrapListenerReady
	client *x509.Certificate
}

func (p *bootstrapDecisionPlan) tlsListener() *bootstrapTLSListener {
	if p == nil {
		return nil
	}
	return &p.listener
}

func (m *bootstrapDecisionManifest) plan(dir string, role Role) (*bootstrapDecisionPlan, error) {
	if m == nil {
		return nil, nil
	}
	listener := bootstrapTLSListener{GRPC: m.GRPC, TLS: m.TLS}
	if !config.ValidTCPAddress(m.GRPC, false) || !listener.plan(dir) || !validBootstrapFilePath(m.ClientCA) || !validBootstrapFilePath(m.ClientCert) {
		return nil, fmt.Errorf("%w: access.%s_decision requires an explicit TLS listener, client CA and enrolled client leaf", errBootstrapManifest, role)
	}
	return &bootstrapDecisionPlan{listener: listener, clientCA: resolvePath(dir, m.ClientCA), clientCert: resolvePath(dir, m.ClientCert)}, nil
}

func (p *bootstrapDecisionPlan) preflight(keys *bootstrapTLSKeys) (*bootstrapDecisionReady, error) {
	if p == nil {
		return nil, nil
	}
	listener, err := p.listener.preflight(keys)
	if err != nil {
		return nil, err
	}
	roots, err := bootstrapRoots(p.clientCA)
	if err != nil {
		return nil, err
	}
	leaf, err := bootstrapPeerLeaf(p.clientCert, roots, "", x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(leaf); err != nil {
		return nil, err
	}
	listener.tls.ClientCAs = roots
	return &bootstrapDecisionReady{bootstrapListenerReady: listener, client: leaf}, nil
}
