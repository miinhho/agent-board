package app

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTestTLSIssuer(t *testing.T, dir, name string) (*x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	mustWork(t, err)
	now := time.Now()
	ca := x509.Certificate{
		Subject: pkix.Name{CommonName: name + " split TLS test CA"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, &ca, &ca, caPub, caKey)
	mustWork(t, err)
	mustWork(t, os.WriteFile(filepath.Join(dir, name+"-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))
	return &ca, caKey
}

func writeSplitTLSLeaf(t *testing.T, dir, name, host string, ca *x509.Certificate, caKey ed25519.PrivateKey) {
	t.Helper()
	leafPub, leafKey, err := ed25519.GenerateKey(rand.Reader)
	mustWork(t, err)
	leaf := x509.Certificate{
		NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		leaf.IPAddresses = []net.IP{ip}
	} else {
		leaf.DNSNames = []string{host}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, &leaf, ca, leafPub, caKey)
	mustWork(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	mustWork(t, err)
	mustWork(t, os.WriteFile(filepath.Join(dir, name+"-leaf.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600))
	mustWork(t, os.WriteFile(filepath.Join(dir, name+"-key.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
}
