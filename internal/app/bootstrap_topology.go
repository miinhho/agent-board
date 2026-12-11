package app

import (
	"crypto"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

func (p bootstrapPlan) validateInstalledListeners() error {
	if p.listenerTLS == nil {
		return fmt.Errorf("%w: installed roles require listener TLS", errBootstrapManifest)
	}
	if p.databases[Inbox].selected() {
		switch {
		case p.access.remote != nil && p.access.remote.inboxServerCert == "":
			return fmt.Errorf("%w: installed split Inbox requires access.inbox_server_cert", errBootstrapManifest)
		case p.access.database != "" && p.inboxListener == nil:
			return fmt.Errorf("%w: joined Inbox requires listeners.inbox", errBootstrapManifest)
		}
	}
	return nil
}

func validateBootstrapListenerSet(root *bootstrapTLSListener, listeners ...*bootstrapTLSListener) error {
	for i, listener := range listeners {
		if listener == nil {
			continue
		}
		if root.TLS.KeyRef.ID == "" {
			return fmt.Errorf("%w: additional listeners require TLS on listeners.grpc", errBootstrapManifest)
		}
		if listenConflict(listener.GRPC, root.GRPC) || listener.TLS.KeyRef.ID == root.TLS.KeyRef.ID {
			return fmt.Errorf("%w: role listeners require distinct addresses and TLS keys", errBootstrapManifest)
		}
		for _, other := range listeners[:i] {
			if other != nil && (listenConflict(listener.GRPC, other.GRPC) || listener.TLS.KeyRef.ID == other.TLS.KeyRef.ID) {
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
	return validateListen(l.GRPC, true) == nil && l.TLS.plan(dir, vault.TLSPrivateKey)
}

type bootstrapListenerReady struct {
	address string
	tls     *tls.Config
}

func (l *bootstrapTLSListener) preflight(snapshot bootstrapSecretResolver, in io.Reader, keys *bootstrapTLSKeys) (bootstrapListenerReady, error) {
	cert, err := bootstrapCertificate(snapshot, l.TLS, in, x509.ExtKeyUsageServerAuth)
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
	if !validTCPAddress(m.GRPC, false) || !listener.plan(dir) || !validBootstrapFilePath(m.ClientCA) || !validBootstrapFilePath(m.ClientCert) {
		return nil, fmt.Errorf("%w: access.%s_decision requires an explicit TLS listener, client CA and enrolled client leaf", errBootstrapManifest, role)
	}
	return &bootstrapDecisionPlan{listener: listener, clientCA: resolvePath(dir, m.ClientCA), clientCert: resolvePath(dir, m.ClientCert)}, nil
}

func (p *bootstrapDecisionPlan) preflight(snapshot bootstrapSecretResolver, cert, ca, client io.Reader, keys *bootstrapTLSKeys) (*bootstrapDecisionReady, error) {
	if p == nil {
		return nil, nil
	}
	listener, err := p.listener.preflight(snapshot, cert, keys)
	if err != nil {
		return nil, err
	}
	roots, err := bootstrapRoots(ca)
	if err != nil {
		return nil, err
	}
	leaf, err := bootstrapPeerLeaf(client, roots, "", x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(leaf); err != nil {
		return nil, err
	}
	listener.tls.ClientCAs = roots
	return &bootstrapDecisionReady{bootstrapListenerReady: listener, client: leaf}, nil
}

func bootstrapPeerLeaf(in io.Reader, roots *x509.CertPool, host string, usage x509.ExtKeyUsage) (*x509.Certificate, error) {
	opts := x509.VerifyOptions{Roots: roots, DNSName: host, KeyUsages: []x509.ExtKeyUsage{usage}}
	var leaf *x509.Certificate
	if err := readBootstrapCertificateBlocks(in, func(der []byte) error {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return errors.New("invalid enrolled peer certificate")
		}
		if leaf == nil {
			leaf = cert
		} else {
			if opts.Intermediates == nil {
				opts.Intermediates = x509.NewCertPool()
			}
			opts.Intermediates.AddCert(cert)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if _, err := leaf.Verify(opts); leaf.IsCA || err != nil {
		return nil, errors.New("enrolled peer certificate is not valid for its configured TLS use")
	}
	return leaf, nil
}

func bootstrapVerifyPeerLeaf(leaf *x509.Certificate) func(tls.ConnectionState) error {
	pin := sha256.Sum256(leaf.Raw)
	return func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || sha256.Sum256(state.VerifiedChains[0][0].Raw) != pin {
			return errors.New("unenrolled decision server certificate")
		}
		return nil
	}
}

var errBootstrapTLSKeyReuse = errors.New("bootstrap TLS identity key is reused")

type bootstrapTLSKeys []crypto.PublicKey

func (keys *bootstrapTLSKeys) add(leaf *x509.Certificate) error {
	key, ok := leaf.PublicKey.(interface{ Equal(crypto.PublicKey) bool })
	if !ok {
		return errors.New("unsupported bootstrap TLS identity key")
	}
	if slices.ContainsFunc(*keys, key.Equal) {
		return errBootstrapTLSKeyReuse
	}
	*keys = append(*keys, leaf.PublicKey)
	return nil
}
