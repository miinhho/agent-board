package app

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/sqlitestate"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	listenerKeyFile        = "listener-key.pem"
	accessKeyFile          = "access-key.pem"
	workspaceAccessKeyFile = "workspace-key.pem"
	testAuthorityID        = "7123456789abcdef0123456789abcdef"
)

func bootstrapStatePath(t *testing.T, root, name string) string {
	t.Helper()
	path := filepath.Join(root, name, name+".sqlite")
	lock, err := sqlitestate.Hold(path)
	mustWork(t, err)
	mustWork(t, lock.Close())
	return path
}

func writeBootstrapFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	for name, data := range files {
		path := resolvePath(dir, name)
		mustWork(t, os.MkdirAll(filepath.Dir(path), 0700))
		mustWork(t, os.WriteFile(path, data, 0600))
	}
}

func inboxBootstrapManifest(listen, access string) string {
	return fmt.Sprintf(`{
  "version": 1, "roles": ["inbox"],
  "listeners": {"grpc": %q, "tls": {"cert":"inbox.pem", "key_file":%q}},
  "access": {"authority_id":%q, "address":%q, "ca":"ca.pem", "inbox_server_cert":"peer.pem", "clients":{"inbox":{
    "cert":"access-client.pem","key_file":%q
  }}},
  "inbox": {"database":{"driver":"sqlite", "data_dir":"state"}, "lease_duration":"20s"}
 }`, listen, listenerKeyFile, testAuthorityID, access, accessKeyFile)
}

func TestBootstrapPublicLocatorsRejectAliasesBeforeResolution(t *testing.T) {
	base := workspaceBootstrapDocument(t, []string{"inbox", "workspace"}, "127.0.0.1:8080", "tls://access.test:443", "https://provider.test")
	base = strings.Replace(base, `"version":`, `"telemetry":{"origin":"https://collector.test","signals":["traces"],"ca":"trust/collector.pem","client_tls":{"cert":"trust/collector-client.pem","key_file":"collector-key.json"}},"version":`, 1)
	dir := t.TempDir()
	plan, err := parseBootstrapManifest([]byte(base), dir)
	mustWork(t, err)
	if plan.listener.TLS.Cert == "" || plan.telemetry.clientTLS == nil {
		t.Fatal("fixture did not select both optional certificate paths")
	}
	for _, tc := range []struct{ name, canonical, alias string }{
		{"listener trailing slash", "listener.pem", "listener.pem/"},
		{"Access roots trailing backslash", "trust/access.pem", `trust/access.pem\`},
		{"Inbox client redundant component", "inbox-client.pem", "./inbox-client.pem"},
		{"Workspace client parent component", "workspace-client.pem", "trust/../workspace-client.pem"},
		{"provider roots repeated slash", "trust/provider.pem", "trust//provider.pem"},
		{"collector roots redundant component", "trust/collector.pem", "trust/./collector.pem"},
		{"collector client mixed separators", "trust/collector-client.pem", `trust/\collector-client.pem`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(base, fmt.Sprintf("%q", tc.canonical), fmt.Sprintf("%q", tc.alias), 1)
			if input == base {
				t.Fatal("fixture did not alter the selected locator")
			}
			_, err := parseBootstrapManifest([]byte(input), dir)
			if !errors.Is(err, errBootstrapManifest) {
				t.Fatal("manifest accepted a raw alias for a selected certificate or CA")
			}
		})
	}
}

func TestBootstrapManifestRejectsAmbiguousOrUnsafeInputs(t *testing.T) {
	dir := t.TempDir()
	base := inboxBootstrapManifest("0.0.0.0:8080", "tls://access.example.test:443")
	for _, tc := range []struct{ name, from, to string }{
		{"duplicate version", `"version": 1`, `"version": 1, "version": 1`},
		{"unknown version", `"version": 1`, `"version": 2`},
		{"unversioned", `"version": 1,`, ``},
		{"duplicate nested field via escaped key", `"ca":"ca.pem"`, `"ca":"other.pem","c\u0061":"ca.pem"`},
		{"folded nested key", `"ca":"ca.pem"`, `"CA":"ca.pem"`},
		{"legacy credential field", `"version": 1`, `"version": 1, "credentials":[{"token":"redact-test-sentinel"}]`},
		{"raw TLS key", `"cert":"access-client.pem"`, `"cert":"access-client.pem","key":"redact-test-sentinel"`},
		{"duplicate roles", `["inbox"]`, `["inbox","inbox"]`},
		{"disabled role section", `"version": 1`, `"version": 1, "workspace":{}`},
		{"missing server storage credentials", `"sqlite"`, `"postgres"`},
		{"non-loopback plain bind", `"tls": {"cert":"inbox.pem", "key_file":"listener-key.pem"}`, `"tls":null`},
		{"plaintext authority", `tls://access.example.test:443`, `127.0.0.1:443`},
		{"credential in authority URL", `tls://access.example.test:443`, `tls://redact-test-sentinel@access.example.test:443`},
		{"legacy key reference", `"key_file":"listener-key.pem"`, `"key_ref":{"id":"a","type":"tls_private_key"}`},
		{"ancestor path", `"listener-key.pem"`, `"../listener-key.pem"`},
		{"vault section", `"version": 1`, `"version": 1,"secrets":{}`},
		{"multiple documents", "", "{} "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(base, tc.from, tc.to, 1)
			if input == base {
				t.Fatal("fixture did not exercise replacement")
			}
			_, err := parseBootstrapManifest([]byte(input), dir)
			if !errors.Is(err, errBootstrapManifest) || strings.Contains(err.Error(), "redact-test-sentinel") {
				t.Fatalf("expected sanitized manifest rejection, got %v", err)
			}
		})
	}
}

func TestBootstrapPreflightPinsScopedSourcesWithoutActivation(t *testing.T) {
	bind, err := net.Listen("tcp", "127.0.0.1:0")
	mustWork(t, err)
	defer func() { _ = bind.Close() }()
	peer, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	mustWork(t, err)
	defer func() { _ = peer.Close() }()

	ca, caKey := bootstrapTestCertificate(t, 1, nil, nil, 0)
	intermediate, intermediateKey := bootstrapTestCertificate(t, 2, ca.Leaf, caKey, 0)
	listener, serverKey := bootstrapTestCertificate(t, 3, intermediate.Leaf, intermediateKey, x509.ExtKeyUsageServerAuth)
	caller, callerKey := bootstrapTestCertificate(t, 4, intermediate.Leaf, intermediateKey, x509.ExtKeyUsageClientAuth)
	otherCA, otherCAKey := bootstrapTestCertificate(t, 5, nil, nil, 0)
	otherLeaf, wrongKey := bootstrapTestCertificate(t, 6, otherCA.Leaf, otherCAKey, x509.ExtKeyUsageServerAuth)
	authorityRoots := bootstrapTestCertificatePEM(otherCA) + "\r\n" + strings.ReplaceAll(bootstrapTestCertificatePEM(ca), "\n", "\r\n")
	listenerChain := bootstrapTestCertificatePEM(listener, intermediate)
	callerChain := bootstrapTestCertificatePEM(caller, intermediate)
	manifest := inboxBootstrapManifest(bind.Addr().String(), "tls://"+peer.Addr().String())
	for _, failure := range []string{
		"", "missing", "wrong key", "wrong TLS purpose", "bad listener intermediate", "bad Access client intermediate", "bad authority CA", "malformed CA PEM then valid CA", "malformed CA DER then valid CA",
	} {
		label := failure
		if label == "" {
			label = "valid"
		}
		t.Run(label, func(t *testing.T) {
			dir := t.TempDir()
			files := map[string][]byte{
				"deployment.json": []byte(manifest), "peer.pem": []byte(bootstrapTestCertificatePEM(otherLeaf)), "inbox.pem": []byte(listenerChain), listenerKeyFile: bootstrapTestKey(t, serverKey), "access-client.pem": []byte(callerChain), accessKeyFile: bootstrapTestKey(t, callerKey), "ca.pem": []byte(authorityRoots),
			}
			var want error
			var diagnostic string
			switch failure {
			case "missing":
				delete(files, accessKeyFile)
				want = config.ErrFile
			case "wrong key":
				files[listenerKeyFile] = bootstrapTestKey(t, wrongKey)
				diagnostic = "invalid certificate and private key pair"
			case "wrong TLS purpose":
				files[listenerKeyFile] = files[accessKeyFile]
				files["inbox.pem"] = []byte(callerChain)
				diagnostic = "does not permit its configured TLS use"
			case "bad listener intermediate", "bad Access client intermediate":
				badDER := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("unused-fixture-sensitive-value")}))
				if failure == "bad listener intermediate" {
					files["inbox.pem"] = []byte(bootstrapTestCertificatePEM(listener) + badDER + bootstrapTestCertificatePEM(intermediate))
				} else {
					files["access-client.pem"] = []byte(bootstrapTestCertificatePEM(caller) + badDER + bootstrapTestCertificatePEM(intermediate))
				}
				diagnostic = "invalid certificate chain"
			case "bad authority CA":
				files["ca.pem"] = []byte("unused-fixture-sensitive-value")
				diagnostic = "invalid certificate bundle"
			case "malformed CA PEM then valid CA":
				files["ca.pem"] = []byte("-----BEGIN CERTIFICATE-----\nunused-fixture-sensitive-value\n-----END CERTIFICATE-----\n" + authorityRoots)
				diagnostic = "invalid certificate bundle"
			case "malformed CA DER then valid CA":
				badDER := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("unused-fixture-sensitive-value")})
				files["ca.pem"] = []byte(string(badDER) + authorityRoots)
				diagnostic = "invalid CA certificate"
			}
			writeBootstrapFiles(t, dir, files)
			ready, err := prepareDeployment(filepath.Join(dir, "deployment.json"))
			if failure == "" {
				mustWork(t, err)
				if ready.databases[Inbox].sqlite != filepath.Join(dir, "state", "inbox.sqlite") || ready.inboxLease != 20*time.Second {
					t.Fatal("preflight did not prepare the selected Inbox storage and lease")
				}
				if ready.listen != bind.Addr().String() || ready.access.target != peer.Addr().String() || ready.access.authorityID != testAuthorityID {
					t.Fatal("preflight did not preserve the distinct bind and Access authority")
				}
				accessTLS := ready.access.clients[Inbox]
				if accessTLS == nil || !ready.listenerTLS.Certificates[0].Leaf.Equal(listener.Leaf) || !accessTLS.Certificates[0].Leaf.Equal(caller.Leaf) {
					t.Fatal("preflight did not prepare the selected TLS pairs")
				}
				for _, pair := range []struct {
					cert  tls.Certificate
					usage x509.ExtKeyUsage
				}{{ready.listenerTLS.Certificates[0], x509.ExtKeyUsageServerAuth}, {accessTLS.Certificates[0], x509.ExtKeyUsageClientAuth}} {
					if len(pair.cert.Certificate) != 2 {
						t.Fatal("preflight lost part of the configured certificate chain")
					}
					inter, err := x509.ParseCertificate(pair.cert.Certificate[1])
					mustWork(t, err)
					pool := x509.NewCertPool()
					pool.AddCert(inter)
					_, err = pair.cert.Leaf.Verify(x509.VerifyOptions{Roots: accessTLS.RootCAs, Intermediates: pool, DNSName: accessTLS.ServerName, KeyUsages: []x509.ExtKeyUsage{pair.usage}})
					mustWork(t, err)
				}
				_, err = otherLeaf.Leaf.Verify(x509.VerifyOptions{Roots: accessTLS.RootCAs, DNSName: accessTLS.ServerName})
				mustWork(t, err)
			} else if err == nil || want != nil && !errors.Is(err, want) || diagnostic != "" && !strings.Contains(err.Error(), diagnostic) || strings.Contains(err.Error(), "unused-fixture-sensitive-value") {
				t.Fatalf("expected a sanitized %s rejection, got %v", failure, err)
			}
			if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
				t.Fatalf("offline preflight touched storage: %v", err)
			}
		})
	}
	mustWork(t, peer.SetDeadline(time.Now().Add(20*time.Millisecond)))
	conn, err := peer.AcceptTCP()
	if err == nil {
		_ = conn.Close()
		t.Fatal("offline preflight contacted the Access endpoint")
	}
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("unexpected Access tripwire error: %v", err)
	}
}

func bootstrapTestCertificate(t *testing.T, serial int64, parent *x509.Certificate, issuer *ecdsa.PrivateKey, usage x509.ExtKeyUsage, names ...string) (tls.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	mustWork(t, err)
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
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
	mustWork(t, err)
	leaf, err := x509.ParseCertificate(der)
	mustWork(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, key
}

func bootstrapTestCertificatePEM(certs ...tls.Certificate) string {
	var out strings.Builder
	for _, cert := range certs {
		_ = pem.Encode(&out, &pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	}
	return out.String()
}

func bootstrapTestKey(t *testing.T, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	mustWork(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}
