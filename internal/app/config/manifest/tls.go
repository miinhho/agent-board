package manifest

import (
	"bytes"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"slices"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/internal/input"
)

func bootstrapCertificate(pair bootstrapKeyPair, usage x509.ExtKeyUsage) (tls.Certificate, error) {
	key, err := readFile(pair.KeyFile, maxCredentialBytes)
	if err != nil {
		return tls.Certificate{}, err
	}
	defer clear(key)
	return bootstrapCertificateWithKey(pair.Cert, key, usage)
}

func bootstrapCertificateWithKey(path string, key []byte, usage x509.ExtKeyUsage) (tls.Certificate, error) {
	certPEM, err := readFile(path, maxCertificateBytes)
	if err != nil {
		return tls.Certificate{}, err
	}
	cert, err := tls.X509KeyPair(certPEM, key)
	// GODEBUG=x509keypairleaf=0 leaves Leaf unset even for a valid pair.
	if err == nil && cert.Leaf == nil {
		cert.Leaf, err = x509.ParseCertificate(cert.Certificate[0])
	}
	if err != nil {
		return tls.Certificate{}, errors.New("invalid certificate and private key pair")
	}
	for _, der := range cert.Certificate[1:] {
		if _, err := x509.ParseCertificate(der); err != nil {
			return tls.Certificate{}, errors.New("invalid certificate chain")
		}
	}
	if len(cert.Leaf.ExtKeyUsage) == 0 && len(cert.Leaf.UnknownExtKeyUsage) == 0 {
		return cert, nil
	}
	for _, permitted := range cert.Leaf.ExtKeyUsage {
		if permitted == usage || permitted == x509.ExtKeyUsageAny {
			return cert, nil
		}
	}
	return tls.Certificate{}, errors.New("certificate does not permit its configured TLS use")
}

func bootstrapRoots(path string) (*x509.CertPool, error) {
	roots := x509.NewCertPool()
	if err := readBootstrapCertificateBlocks(path, func(der []byte) error {
		cert, err := x509.ParseCertificate(der)
		if err != nil || !cert.IsCA {
			return errors.New("invalid CA certificate")
		}
		roots.AddCert(cert)
		return nil
	}); err != nil {
		return nil, err
	}
	return roots, nil
}

func readBootstrapCertificateBlocks(path string, visit func([]byte) error) error {
	data, err := readFile(path, maxCertificateBytes)
	if err != nil {
		return err
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return errors.New("invalid certificate bundle")
	}
	for rest := data; len(rest) != 0; rest = bytes.TrimSpace(rest) {
		if !bytes.HasPrefix(rest, []byte("-----BEGIN CERTIFICATE-----")) {
			return errors.New("invalid certificate bundle")
		}
		// Decode searches past malformed blocks. Isolate each block so a
		// later valid certificate cannot hide a damaged one.
		current, next := rest, []byte(nil)
		if i := bytes.Index(rest, []byte("\n-----BEGIN ")); i >= 0 {
			current, next = rest[:i+1], rest[i+1:]
		}
		block, trailing := pem.Decode(current)
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 || len(bytes.TrimSpace(trailing)) != 0 {
			return errors.New("invalid certificate bundle")
		}
		if err := visit(block.Bytes); err != nil {
			return err
		}
		rest = next
	}
	return nil
}

func bootstrapPeerLeaf(path string, roots *x509.CertPool, host string, usage x509.ExtKeyUsage) (*x509.Certificate, error) {
	opts := x509.VerifyOptions{Roots: roots, DNSName: host, KeyUsages: []x509.ExtKeyUsage{usage}}
	var leaf *x509.Certificate
	if err := readBootstrapCertificateBlocks(path, func(der []byte) error {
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

type bootstrapAccessPeer struct {
	target, serverName, ca, serverCert string
}

type bootstrapPeerManifest struct {
	Address    string `json:"address"`
	CA         string `json:"ca"`
	ServerCert string `json:"server_cert"`
}

func (p *bootstrapPeerManifest) plan(dir string) (*bootstrapAccessPeer, error) {
	if p == nil {
		return nil, nil
	}
	target, secure, err := config.PeerTarget(p.Address)
	if err != nil || !secure || !validBootstrapFilePath(p.CA) || !validBootstrapFilePath(p.ServerCert) {
		return nil, fmt.Errorf("%w: peer requires TLS address, CA and enrolled server certificate", errBootstrapManifest)
	}
	host, _, _ := net.SplitHostPort(target)
	return &bootstrapAccessPeer{target: target, serverName: host, ca: input.ResolvePath(dir, p.CA), serverCert: input.ResolvePath(dir, p.ServerCert)}, nil
}

func (p *bootstrapAccessPeer) preflight(keys *bootstrapTLSKeys) (*tls.Config, error) {
	roots, err := bootstrapRoots(p.ca)
	if err != nil {
		return nil, err
	}
	leaf, err := bootstrapPeerLeaf(p.serverCert, roots, p.serverName, x509.ExtKeyUsageServerAuth)
	if err != nil {
		return nil, err
	}
	if err := keys.add(leaf); err != nil {
		return nil, err
	}
	return &tls.Config{ServerName: p.serverName, RootCAs: roots, VerifyConnection: config.VerifyPeerLeaf(leaf), MinVersion: tls.VersionTLS12}, nil
}
