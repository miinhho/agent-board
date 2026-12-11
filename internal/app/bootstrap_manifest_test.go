package app

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

const (
	listenerKeyID        = vault.EntryID("0123456789abcdef0123456789abcdef")
	accessKeyID          = vault.EntryID("1123456789abcdef0123456789abcdef")
	unusedKeyID          = vault.EntryID("2123456789abcdef0123456789abcdef")
	workspaceAccessKeyID = vault.EntryID("6123456789abcdef0123456789abcdef")
	testAuthorityID      = "7123456789abcdef0123456789abcdef"
)

func bootstrapTestIdentity(t *testing.T) *age.X25519Identity {
	t.Helper()
	//nolint:staticcheck // The native custody format accepts exactly one classical X25519 identity.
	identity, err := age.GenerateX25519Identity()
	mustWork(t, err)
	return identity
}

func inboxBootstrapManifest(listen, access, source string) string {
	return fmt.Sprintf(`{
	  "version": 1,
	  "scope_id": "inbox-test",
	  "roles": ["inbox"],
	  "listeners": {"grpc": %q, "tls": {"cert":"inbox.pem", "key_ref":{"id":%q,"type":"tls_private_key"}}},
	  "access": {"authority_id":%q, "address":%q, "ca":"ca.pem", "clients":{"inbox":{
	    "cert":"access-client.pem","key_ref":{"id":%q,"type":"tls_private_key"}
	  }}},
	  "inbox": {"database":{"driver":"sqlite", "data_dir":"state"}, "lease_duration":"20s"},
	  "secrets": %s
	}`, listen, listenerKeyID, testAuthorityID, access, accessKeyID, source)
}

func TestBootstrapPublicLocatorsRejectAliasesBeforeResolution(t *testing.T) {
	const source = `{"source":"age","path":"bundle/vault.age","unlock":"identity","identity_path":"key/identity.age"}`
	base := workspaceBootstrapDocument(t, []string{"inbox", "workspace"}, "127.0.0.1:0", "tls://access.test:443", "https://provider.test", source)
	base = strings.Replace(base, `"grpc":"127.0.0.1:0"`, fmt.Sprintf(`"grpc":"127.0.0.1:0","tls":{"cert":"trust/listener.pem","key_ref":{"id":%q,"type":"tls_private_key"}}`, listenerKeyID), 1)
	base = strings.Replace(base, `"secrets":`, fmt.Sprintf(`"telemetry":{"origin":"https://collector.test","signals":["traces"],"ca":"trust/collector.pem","client_tls":{"cert":"trust/collector-client.pem","key_ref":{"id":%q,"type":"otlp_client_key"}}},"secrets":`, otlpClientKeyID), 1)
	dir := t.TempDir()
	plan, err := parseBootstrapManifest([]byte(base), dir)
	mustWork(t, err)
	if plan.listenerTLS == nil || plan.telemetry.clientTLS == nil {
		t.Fatal("fixture did not select both optional certificate paths")
	}
	for _, tc := range []struct{ name, canonical, alias string }{
		{"listener trailing slash", "trust/listener.pem", "trust/listener.pem/"},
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
	base := inboxBootstrapManifest("0.0.0.0:8080", "tls://access.example.test:443", `{"source":"mounted","path":"bundle.json"}`)
	for _, tc := range []struct{ name, from, to string }{
		{"duplicate version", `"version": 1`, `"version": 1, "version": 1`},
		{"unknown version", `"version": 1`, `"version": 2`},
		{"unversioned", `"version": 1,`, ``},
		{"duplicate nested field via escaped key", `"source":"mounted"`, `"source":"age","sourc\u0065":"mounted"`},
		{"folded nested key", `"ca":"ca.pem"`, `"CA":"ca.pem"`},
		{"legacy credential field", `"version": 1`, `"version": 1, "credentials":[{"token":"redact-test-sentinel"}]`},
		{"raw TLS key", `"cert":"access-client.pem"`, `"cert":"access-client.pem","key":"redact-test-sentinel"`},
		{"duplicate roles", `["inbox"]`, `["inbox","inbox"]`},
		{"disabled role section", `"version": 1`, `"version": 1, "workspace":{}`},
		{"missing server storage credentials", `"sqlite"`, `"postgres"`},
		{"non-loopback plain bind", `"tls": {"cert":"inbox.pem", "key_ref":{"id":"0123456789abcdef0123456789abcdef","type":"tls_private_key"}}`, `"tls":null`},
		{"plaintext authority", `tls://access.example.test:443`, `127.0.0.1:443`},
		{"credential in authority URL", `tls://access.example.test:443`, `tls://redact-test-sentinel@access.example.test:443`},
		{"untyped key", `"tls_private_key"`, `"database_password"`},
		{"ancestor path", `"bundle.json"`, `"../bundle.json"`},
		{"source disagreement", `"bundle.json"`, `"bundle.json","unlock":"identity","identity_path":"identity"`},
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

func TestBootstrapMountedSourceRequiresExactSlotsAndPins(t *testing.T) {
	dir := filepath.ToSlash(t.TempDir())
	pin := strings.Repeat("12", 32)
	pinned := json.RawMessage(fmt.Sprintf("%q", pin))
	mounted := bootstrapSecretSource{Source: "mounted", Path: dir + "/secrets.json"}
	encrypted := bootstrapSecretSource{Source: "age", Path: dir + "/secrets.age", Unlock: "identity", IdentityPath: dir + "/identity.age"}
	for _, tc := range []struct {
		name                     string
		source                   bootstrapSecretSource
		bundlePin                string
		identityPin              json.RawMessage
		wantBundle, wantIdentity string
	}{
		{"mounted v1", mounted, pin, nil, "secrets.json", ""},
		{"age identity", encrypted, pin, pinned, "secrets.age", "identity.age"},
		{"mounted extraneous pin", mounted, pin, pinned, "", ""},
		{"mounted explicit null pin", mounted, pin, json.RawMessage("null"), "", ""},
		{"mounted explicit empty pin", mounted, pin, json.RawMessage(`""`), "", ""},
		{"age absent pin", encrypted, pin, nil, "", ""},
		{"age invalid pin", encrypted, pin, json.RawMessage(`"bad"`), "", ""},
		{"age malformed ciphertext pin", encrypted, strings.Repeat("z", 64), pinned, "", ""},
		{"age relative ciphertext", bootstrapSecretSource{Source: "age", Path: "secrets.age", Unlock: "identity", IdentityPath: encrypted.IdentityPath}, pin, pinned, "", ""},
		{"age relative identity", bootstrapSecretSource{Source: "age", Path: encrypted.Path, Unlock: "identity", IdentityPath: "identity.age"}, pin, pinned, "", ""},
		{"age passphrase", bootstrapSecretSource{Source: "age", Path: encrypted.Path, Unlock: "passphrase"}, pin, pinned, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.source.plan(dir) {
				t.Fatal("fixture was not syntactically valid")
			}
			selected, err := tc.source.selectMounted(dir, tc.bundlePin, tc.identityPin)
			if tc.wantBundle == "" {
				if !errors.Is(err, errBootstrapCustody) {
					t.Fatalf("unexpected refusal: %v", err)
				}
				return
			}
			mustWork(t, err)
			if selected.bundle != tc.wantBundle || selected.identity != tc.wantIdentity {
				t.Fatal("the declared source did not select its enrolled slots")
			}
		})
	}
}

func TestBootstrapMountedAgeRefusesWrongIdentity(t *testing.T) {
	key, wrong := bootstrapTestIdentity(t), bootstrapTestIdentity(t)
	binding := vault.Binding{ScopeID: "inbox-test", Roles: []string{"inbox"}}
	bundle := bootstrapTestBundle(t, binding, map[vault.EntryID]vault.Entry{}, key.Recipient())
	plan := bootstrapPlan{binding: binding, secrets: bootstrapSecretSource{Source: "age", Unlock: "identity"}}
	source := bootstrapMountedSource{bundle: "secrets.age", identity: "identity.age", bundlePin: sha256.Sum256(bundle)}
	open := func(slot string) (io.ReadCloser, error) {
		if slot == source.bundle {
			return io.NopCloser(bytes.NewReader(bundle)), nil
		}
		if slot == source.identity {
			return io.NopCloser(strings.NewReader(wrong.String())), nil
		}
		return nil, errBootstrapCustody
	}
	source.identityPin = sha256.Sum256([]byte(key.String()))
	if _, err := plan.preflightMounted(bootstrapInputs{}, source, open); bootstrapFailureCategory(err) != "secret-custody" {
		t.Fatalf("unpinned identity: %v", err)
	}
	source.identityPin = sha256.Sum256([]byte(wrong.String()))
	if _, err := plan.preflightMounted(bootstrapInputs{}, source, open); bootstrapFailureCategory(err) != "secret-unlock" {
		t.Fatalf("pinned wrong identity: %v", err)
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
	unlock := bootstrapTestIdentity(t)
	wrongIdentity := bootstrapTestIdentity(t)
	const mounted = `{"source":"mounted","path":"projected/bundle.json"}`
	const encrypted = `{"source":"age","path":"vault/bundle.age","unlock":"identity","identity_path":"custody/key.age"}`

	for _, tc := range []struct {
		name, source string
		age          bool
	}{{"mounted", mounted, false}, {"age_identity", encrypted, true}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			plan, err := parseBootstrapManifest([]byte(inboxBootstrapManifest(bind.Addr().String(), "tls://"+peer.Addr().String(), tc.source)), dir)
			mustWork(t, err)
			if plan.access.remote.ca != filepath.Join(dir, "ca.pem") || plan.listenerTLS.Cert != filepath.Join(dir, "inbox.pem") || plan.access.remote.clients[Inbox].Cert != filepath.Join(dir, "access-client.pem") || !filepath.IsAbs(plan.secrets.Path) {
				t.Fatal("input locators did not resolve against the supplied manifest directory")
			}
			if tc.age && plan.secrets.IdentityPath != filepath.Join(dir, "custody", "key.age") {
				t.Fatal("identity locator did not resolve independently of the ciphertext")
			}
			for _, failure := range []string{
				"", "missing", "wrong type", "wrong scope", "wrong roles", "wrong key", "wrong TLS purpose",
				"bad listener intermediate", "bad Access client intermediate", "bad authority CA",
				"malformed CA PEM then valid CA", "malformed CA DER then valid CA",
				"damaged source", "wrong source", "wrong unlock",
			} {
				if !tc.age && failure == "wrong unlock" {
					continue
				}
				label := failure
				if label == "" {
					label = "valid"
				}
				t.Run(label, func(t *testing.T) {
					binding := vault.Binding{ScopeID: "inbox-test", Roles: []string{"inbox"}}
					entries := map[vault.EntryID]vault.Entry{
						listenerKeyID: {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, serverKey)},
						accessKeyID:   {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, callerKey)},
						unusedKeyID:   {Type: vault.TLSPrivateKey, Value: []byte("unused-fixture-sensitive-value")},
					}
					in := bootstrapInputs{
						listenerCert: strings.NewReader(listenerChain),
						accessCerts:  map[Role]io.Reader{Inbox: strings.NewReader(callerChain)},
						accessCA:     strings.NewReader(authorityRoots),
					}
					var want error
					var diagnostic string
					switch failure {
					case "missing":
						delete(entries, accessKeyID)
						want = vault.ErrEntryNotFound
					case "wrong type":
						entries[accessKeyID] = vault.Entry{Type: vault.WorkspaceAPIKey, Value: []byte("unused-fixture-sensitive-value")}
						want = vault.ErrEntryType
					case "wrong scope":
						binding.ScopeID = "different-service"
						want = vault.ErrBindingMismatch
					case "wrong roles":
						binding.Roles = []string{"inbox", "execution"}
						want = vault.ErrBindingMismatch
					case "wrong key":
						entries[listenerKeyID] = vault.Entry{Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, wrongKey)}
						diagnostic = "invalid certificate and private key pair"
					case "wrong TLS purpose":
						entries[listenerKeyID] = entries[accessKeyID]
						in.listenerCert = strings.NewReader(callerChain)
						diagnostic = "does not permit its configured TLS use"
					case "bad listener intermediate", "bad Access client intermediate":
						badDER := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("unused-fixture-sensitive-value")}))
						if failure == "bad listener intermediate" {
							in.listenerCert = strings.NewReader(bootstrapTestCertificatePEM(listener) + badDER + bootstrapTestCertificatePEM(intermediate))
						} else {
							in.accessCerts[Inbox] = strings.NewReader(bootstrapTestCertificatePEM(caller) + badDER + bootstrapTestCertificatePEM(intermediate))
						}
						diagnostic = "invalid certificate chain"
					case "bad authority CA":
						in.accessCA = strings.NewReader("unused-fixture-sensitive-value")
						diagnostic = "invalid certificate bundle"
					case "malformed CA PEM then valid CA":
						in.accessCA = strings.NewReader("-----BEGIN CERTIFICATE-----\nunused-fixture-sensitive-value\n-----END CERTIFICATE-----\n" + authorityRoots)
						diagnostic = "invalid certificate bundle"
					case "malformed CA DER then valid CA":
						badDER := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("unused-fixture-sensitive-value")})
						in.accessCA = strings.NewReader(string(badDER) + authorityRoots)
						diagnostic = "invalid CA certificate"
					}
					var recipient *age.X25519Recipient
					if tc.age != (failure == "wrong source") {
						recipient = unlock.Recipient()
					}
					bundle := bootstrapTestBundle(t, binding, entries, recipient)
					if failure == "damaged source" {
						bundle = bundle[:len(bundle)/2]
						diagnostic = "secrets: "
					}
					in.source = bytes.NewReader(bundle)
					if tc.age {
						key := unlock
						if failure == "wrong unlock" {
							key = wrongIdentity
							want = vault.ErrUnlock
						}
						in.identity = strings.NewReader(key.String())
					}
					if failure == "wrong source" {
						diagnostic = "secrets: "
					}

					ready, err := plan.preflight(in, nil)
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

func bootstrapTestBundle(t *testing.T, binding vault.Binding, entries map[vault.EntryID]vault.Entry, recipient *age.X25519Recipient) []byte {
	t.Helper()
	if recipient != nil {
		snapshot, err := vault.NewSnapshot(binding, 1, entries)
		mustWork(t, err)
		var cipher bytes.Buffer
		mustWork(t, vault.SealX25519(&cipher, snapshot, recipient))
		return cipher.Bytes()
	}
	wire := make(map[vault.EntryID]map[string]any, len(entries))
	for id, entry := range entries {
		wire[id] = map[string]any{"type": entry.Type, "value": entry.Value}
	}
	bundle, err := json.Marshal(map[string]any{"version": 1, "scope_id": binding.ScopeID, "roles": binding.Roles, "generation": 1, "entries": wire})
	mustWork(t, err)
	return bundle
}

func bootstrapTestKey(t *testing.T, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(key)
	mustWork(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}
