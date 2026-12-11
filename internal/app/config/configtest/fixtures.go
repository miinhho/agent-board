package configtest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	ListenerKeyFile        = "listener-key.pem"
	AccessKeyFile          = "access-key.pem"
	WorkspaceAccessKeyFile = "workspace-key.pem"
	TestAuthorityID        = "7123456789abcdef0123456789abcdef"
)

func WriteBootstrapFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	for name, data := range files {
		path := name
		if !filepath.IsAbs(path) {
			path = filepath.Join(dir, path)
		}
		MustWork(t, os.MkdirAll(filepath.Dir(path), 0700))
		MustWork(t, os.WriteFile(path, data, 0600))
	}
}

func BootstrapTestCertificate(t *testing.T, serial int64, parent *x509.Certificate, issuer *ecdsa.PrivateKey, usage x509.ExtKeyUsage, names ...string) (tls.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	MustWork(t, err)
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		Subject:               pkix.Name{CommonName: fmt.Sprintf("Agent Board test certificate %d", serial)},
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature,
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:    names,
	}
	if usage == 0 {
		template.IsCA = true
		template.KeyUsage |= x509.KeyUsageCertSign
	}
	if parent == nil {
		parent, issuer = template, key
	} else if usage != 0 {
		template.ExtKeyUsage = []x509.ExtKeyUsage{usage}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, &key.PublicKey, issuer)
	MustWork(t, err)
	leaf, err := x509.ParseCertificate(der)
	MustWork(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, key
}

func BootstrapTestCertificatePEM(certs ...tls.Certificate) string {
	var out strings.Builder
	for _, cert := range certs {
		_ = pem.Encode(&out, &pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	}
	return out.String()
}

func BootstrapTestKey(t *testing.T, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	MustWork(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func MustWork(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
