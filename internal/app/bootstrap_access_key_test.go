package app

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
	"io"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/vault"
)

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
	const source = `{"source":"mounted","path":"bundle"}`
	const origin = "https://provider.test"
	for _, name := range []string{"between roles", "between listener and role", "distinct role keys"} {
		t.Run(name, func(t *testing.T) {
			manifest := workspaceBootstrapDocument(t, []string{"inbox", "workspace"}, "127.0.0.1:0", "tls://access.test:443", origin, source)
			provider, err := json.Marshal(map[string]string{"origin": origin, "api_key": providerFixtureKey})
			mustWork(t, err)
			entries := map[vault.EntryID]vault.Entry{
				accessKeyID:          {Type: vault.TLSPrivateKey, Value: keyPEM},
				workspaceAccessKeyID: {Type: vault.TLSPrivateKey, Value: keyPEM},
				providerKeyID:        {Type: vault.WorkspaceAPIKey, Value: provider},
			}
			in := bootstrapInputs{
				accessCA:   strings.NewReader(bootstrapTestCertificatePEM(ca)),
				providerCA: strings.NewReader(bootstrapTestCertificatePEM(ca)),
				accessCerts: map[Role]io.Reader{
					Inbox: pemCertificateReader(inbox), Workspace: pemCertificateReader(workspace),
				},
			}
			switch name {
			case "between listener and role":
				manifest = inboxBootstrapManifest("127.0.0.1:0", "tls://access.test:443", source)
				entries[listenerKeyID] = vault.Entry{Type: vault.TLSPrivateKey, Value: keyPEM}
				in.listenerCert = pemCertificateReader(listener)
			case "distinct role keys":
				entries[workspaceAccessKeyID] = vault.Entry{Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, distinctKey)}
				in.accessCerts[Workspace] = pemCertificateReader(distinct.Leaf)
			}
			plan, err := parseBootstrapManifest([]byte(manifest), t.TempDir())
			mustWork(t, err)
			in.source = bytes.NewReader(bootstrapTestBundle(t, plan.binding, entries, nil))
			ready, err := plan.preflight(in, nil)
			if name == "distinct role keys" {
				mustWork(t, err)
				if len(ready.access.clients) != 2 {
					t.Fatal("distinct keys did not prepare both clients")
				}
			} else if err == nil || !strings.Contains(err.Error(), "client identity is reused") || ready.access.clients != nil {
				t.Fatalf("preflight did not refuse the duplicated parsed identity: %v", err)
			}
		})
	}
}

func pemCertificateReader(cert *x509.Certificate) io.Reader {
	return bytes.NewReader(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}))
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
