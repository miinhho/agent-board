package manifest

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestBootstrapManifestRejectsCrossRoleAccessInputs(t *testing.T) {
	split := workspaceBootstrapDocument(t, []string{"inbox", "workspace"}, "127.0.0.1:8080", "tls://access.test:443", "https://sandbox.test")
	local := fmt.Sprintf(`{"version":1,"roles":["access"],"listeners":{"grpc":"127.0.0.1:8080","tls":{"cert":"access.pem","key_file":"access.key"}},
	  "access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"state"}}}`, testAuthorityID)
	dir := t.TempDir()
	if _, err := parseBootstrapManifest([]byte(local), dir); err != nil {
		t.Fatalf("explicit Access-only SQLite plan failed: %v", err)
	}
	const sentinel = "synthetic-invalid-config-value-never-echo"
	for _, tc := range []struct{ name, manifest, from, to string }{
		{"local cannot specify authority target", local, `"authority_id":`, `"address":"tls://access.test:443","authority_id":`},
		{"local cannot specify an empty authority target", local, `"authority_id":`, `"address":"","authority_id":`},
		{"local cannot specify remote CA", local, `"authority_id":`, `"ca":"remote.pem","authority_id":`},
		{"local cannot specify split clients", local, `"authority_id":`, `"clients":{},"authority_id":`},
		{"local cannot null out split clients", local, `"authority_id":`, `"clients":null,"authority_id":`},
		{"local cannot null out an unselected role", local, `"version":`, `"workspace":null,"version":`},
		{"split cannot specify Access store", split, `"authority_id":`, `"database":{"driver":"sqlite","data_dir":"second"},"authority_id":`},
		{"split cannot null out Access store", split, `"authority_id":`, `"database":null,"authority_id":`},
		{"split cannot substitute unselected client", split, `"workspace":{"cert":`, `"access":{"cert":`},
		{"split cannot duplicate client map key", split, `"workspace":{"cert":`, `"inb\u006fx":{"cert":`},
		{"split clients have distinct files", split, string(workspaceAccessKeyFile), string(accessKeyFile)},
		{"wrong authority ID representation", split, testAuthorityID, sentinel},
		{"no Access bearer provisioning in manifest", split, `"authority_id":`, `"token":"` + sentinel + `","authority_id":`},
		{"no manifest-selected Vault", local, `"version":`, `"secrets":{},"version":`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(tc.manifest, tc.from, tc.to, 1)
			if input == tc.manifest {
				t.Fatal("fixture did not mutate the target field")
			}
			_, err := parseBootstrapManifest([]byte(input), dir)
			if FailureCategory(err) != "manifest-invalid" || strings.Contains(err.Error(), sentinel) {
				t.Fatal("expected a sanitized manifest-invalid rejection")
			}
		})
	}
}

func TestBootstrapSplitAccessRejectsEquivalentEncodedTLSKeys(t *testing.T) {
	ca, signer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	mustWork(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	inbox := bootstrapRSAKeyCertificate(t, ca.Leaf, signer, &key.PublicKey, 2, x509.ExtKeyUsageClientAuth, false)
	workspace := bootstrapRSAKeyCertificate(t, ca.Leaf, signer, &key.PublicKey, 3, x509.ExtKeyUsageClientAuth, true)
	listener := bootstrapRSAKeyCertificate(t, ca.Leaf, signer, &key.PublicKey, 4, x509.ExtKeyUsageServerAuth, true)
	for _, alternative := range []*x509.Certificate{workspace, listener} {
		if bytes.Equal(inbox.RawSubjectPublicKeyInfo, alternative.RawSubjectPublicKeyInfo) || !inbox.PublicKey.(*rsa.PublicKey).Equal(alternative.PublicKey) {
			t.Fatal("fixture did not produce different encodings of the same parsed RSA key")
		}
	}
	distinct, distinctKey := bootstrapTestCertificate(t, 5, ca.Leaf, signer, x509.ExtKeyUsageClientAuth)
	const origin = "https://provider.test"
	for _, name := range []string{"between roles", "between listener and role", "distinct role keys"} {
		t.Run(name, func(t *testing.T) {
			manifest := workspaceBootstrapDocument(t, []string{"inbox", "workspace"}, "127.0.0.1:0", "tls://access.test:443", origin)
			provider, err := json.Marshal(map[string]string{"origin": origin, "api_key": providerFixtureKey})
			mustWork(t, err)
			dir := t.TempDir()
			files := mixedTLSFiles(t, ca, signer)
			files["trust/provider.pem"] = []byte(bootstrapTestCertificatePEM(ca))
			files["trust/execd.pem"] = files["trust/provider.pem"]
			files[providerKeyFile] = provider
			files[accessKeyFile], files[workspaceAccessKeyFile] = keyPEM, keyPEM
			files["inbox-client.pem"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: inbox.Raw})
			files["workspace-client.pem"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: workspace.Raw})
			switch name {
			case "between listener and role":
				files[listenerKeyFile] = keyPEM
				files["listener.pem"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: listener.Raw})
			case "distinct role keys":
				files[workspaceAccessKeyFile] = bootstrapTestKey(t, distinctKey)
				files["workspace-client.pem"] = []byte(bootstrapTestCertificatePEM(distinct))
			}
			writeBootstrapFiles(t, dir, files)
			plan, err := parseBootstrapManifest([]byte(manifest), dir)
			mustWork(t, err)
			ready, err := plan.preflight()
			if name == "distinct role keys" {
				mustWork(t, err)
				if len(ready.Access.Clients) != 2 {
					t.Fatal("distinct keys did not prepare both clients")
				}
			} else if !errors.Is(err, errBootstrapTLSKeyReuse) || ready.Access.Clients != nil {
				t.Fatalf("preflight did not refuse the duplicated parsed identity: %v", err)
			}
		})
	}
}

func bootstrapRSAKeyCertificate(t *testing.T, ca *x509.Certificate, signer crypto.Signer, key *rsa.PublicKey, serial int64, usage x509.ExtKeyUsage, alternate bool) *x509.Certificate {
	t.Helper()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage},
		SignatureAlgorithm: x509.ECDSAWithSHA256,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, key, signer)
	mustWork(t, err)
	if alternate {
		var signed struct {
			TBS       asn1.RawValue
			Algorithm pkix.AlgorithmIdentifier
			Signature asn1.BitString
		}
		_, err := asn1.Unmarshal(der, &signed)
		mustWork(t, err)
		spki, err := x509.MarshalPKIXPublicKey(key)
		mustWork(t, err)
		var publicKey struct {
			Algorithm pkix.AlgorithmIdentifier
			Value     asn1.BitString
		}
		_, err = asn1.Unmarshal(spki, &publicKey)
		mustWork(t, err)
		// Go parses the PKCS#1 sequence from the BIT STRING and ignores the
		// bytes after that sequence. Sign the actual alternate encoding.
		publicKey.Value.Bytes = append(bytes.Clone(publicKey.Value.Bytes), asn1.NullBytes...)
		publicKey.Value.BitLength = len(publicKey.Value.Bytes) * 8
		alteredSPKI, err := asn1.Marshal(publicKey)
		mustWork(t, err)
		before, after, found := bytes.Cut(signed.TBS.Bytes, spki)
		if !found {
			t.Fatal("fixture certificate did not contain the canonical SPKI")
		}
		signed.TBS = asn1.RawValue{Class: asn1.ClassUniversal, Tag: asn1.TagSequence, IsCompound: true, Bytes: bytes.Join([][]byte{before, alteredSPKI, after}, nil)}
		unsigned, err := asn1.Marshal(signed.TBS)
		mustWork(t, err)
		digest := sha256.Sum256(unsigned)
		signature, err := signer.Sign(rand.Reader, digest[:], crypto.SHA256)
		mustWork(t, err)
		signed.Signature = asn1.BitString{Bytes: signature, BitLength: len(signature) * 8}
		der, err = asn1.Marshal(signed)
		mustWork(t, err)
	}
	cert, err := x509.ParseCertificate(der)
	mustWork(t, err)
	mustWork(t, cert.CheckSignatureFrom(ca))
	return cert
}
