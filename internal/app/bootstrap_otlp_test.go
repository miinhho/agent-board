package app

import (
	"bytes"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	otlpHeaderID      = vault.EntryID("4123456789abcdef0123456789abcdef")
	otlpClientKeyID   = vault.EntryID("5123456789abcdef0123456789abcdef")
	otlpFixtureHeader = "Bearer synthetic-only-collector-credential"
)

func TestBootstrapOTLPPreflightBindsSelectedExportersOffline(t *testing.T) {
	listen := func() *net.TCPListener {
		t.Helper()
		ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		mustWork(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	bind, access, provider, collector := listen(), listen(), listen(), listen()
	origin, providerOrigin := "https://"+collector.Addr().String(), "https://"+provider.Addr().String()
	accessCA, accessCAKey := bootstrapTestCertificate(t, 1, nil, nil, 0)
	accessCert, accessKey := bootstrapTestCertificate(t, 2, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageClientAuth)
	providerCA, _ := bootstrapTestCertificate(t, 3, nil, nil, 0)
	collectorCA, collectorCAKey := bootstrapTestCertificate(t, 4, nil, nil, 0)
	collectorCert, _ := bootstrapTestCertificate(t, 5, collectorCA.Leaf, collectorCAKey, x509.ExtKeyUsageServerAuth)
	clientCert, clientKey := bootstrapTestCertificate(t, 6, collectorCA.Leaf, collectorCAKey, x509.ExtKeyUsageClientAuth)
	workspaceAccessCert, workspaceAccessKey := bootstrapTestCertificate(t, 7, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageClientAuth)
	unlock, err := age.GenerateX25519Identity()
	mustWork(t, err)

	for _, mode := range []struct {
		name, source string
		identity     *age.X25519Identity
	}{
		{"mounted", `{"source":"mounted","path":"bundle"}`, nil},
		{"age", `{"source":"age","path":"bundle.age","unlock":"identity","identity_path":"custody/age.key"}`, unlock},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, tc := range []struct {
				name, diagnostic string
				want             error
			}{
				{name: "all selected credentials"},
				{name: "telemetry disabled"},
				{name: "missing selected header", want: vault.ErrEntryNotFound},
				{name: "mistyped selected client key", want: vault.ErrEntryType},
				{name: "header intended for another origin", diagnostic: "OTLP header destination does not match"},
				{name: "client key not intended for selected metrics", diagnostic: "OTLP client key destination does not match"},
				{name: "routing header", diagnostic: "invalid OTLP header payload"},
				{name: "header injection", diagnostic: "invalid OTLP header payload"},
				{name: "invalid trust before valid root", diagnostic: "telemetry: CA: invalid certificate bundle"},
				{name: "ambient file", diagnostic: "OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY"},
				{name: "ambient value", diagnostic: "OTEL_EXPORTER_OTLP_HEADERS"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					dir := t.TempDir()
					roles := []string{"inbox", "workspace"}
					manifest := workspaceBootstrapDocument(t, roles, bind.Addr().String(), "tls://"+access.Addr().String(), providerOrigin, mode.source)
					keepTelemetry := tc.name != "telemetry disabled"
					if keepTelemetry {
						manifest = strings.Replace(manifest, `"secrets":`, fmt.Sprintf(`"telemetry":{"origin":%q,"signals":["metrics","traces"],"ca":"collector.pem",
							"header_ref":{"id":%q,"type":"otlp_header"},"client_tls":{"cert":"collector-client.pem","key_ref":{"id":%q,"type":"otlp_client_key"}}},"secrets":`, origin, otlpHeaderID, otlpClientKeyID), 1)
					}
					plan, err := parseBootstrapManifest([]byte(manifest), dir)
					mustWork(t, err)
					if keepTelemetry && (plan.telemetry.ca != filepath.Join(dir, "collector.pem") || plan.telemetry.clientTLS.Cert != filepath.Join(dir, "collector-client.pem")) {
						t.Fatal("telemetry input locators did not use the deployment directory")
					}

					trust := strings.NewReader(bootstrapTestCertificatePEM(collectorCA))
					in := bootstrapInputs{
						accessCA: strings.NewReader(bootstrapTestCertificatePEM(accessCA)),
						accessCerts: map[Role]io.Reader{
							Inbox:     strings.NewReader(bootstrapTestCertificatePEM(accessCert)),
							Workspace: strings.NewReader(bootstrapTestCertificatePEM(workspaceAccessCert)),
						},
						providerCA: strings.NewReader(bootstrapTestCertificatePEM(providerCA)),
						otlpCA:     trust, otlpClientCert: strings.NewReader(bootstrapTestCertificatePEM(clientCert)),
					}
					destination := bootstrapOTLPDestination{Origin: origin, Signals: []string{"traces", "metrics"}}
					header := bootstrapOTLPHeader{Destination: destination, Name: "Authorization", Value: otlpFixtureHeader}
					key := bootstrapOTLPClientKey{Destination: destination, KeyPEM: bootstrapTestKey(t, clientKey)}
					const forbiddenFile = "never-open-ambient-sensitive-key-file"
					switch tc.name {
					case "telemetry disabled":
						t.Setenv("OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY", forbiddenFile)
					case "header intended for another origin":
						header.Destination.Origin = providerOrigin
					case "client key not intended for selected metrics":
						key.Destination.Signals = []string{"traces"}
					case "routing header":
						header.Name = "Host"
					case "header injection":
						header.Value += "\r\nX-Other: fail"
					case "invalid trust before valid root":
						in.otlpCA = strings.NewReader("-----BEGIN CERTIFICATE-----\nnot-valid-pem\n-----END CERTIFICATE-----\n" + bootstrapTestCertificatePEM(collectorCA))
					case "ambient file":
						t.Setenv("OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY", forbiddenFile)
					case "ambient value":
						t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", otlpFixtureHeader)
					}
					providerPayload, err := json.Marshal(map[string]string{"origin": providerOrigin, "api_key": providerFixtureKey})
					mustWork(t, err)
					headerPayload, err := json.Marshal(header)
					mustWork(t, err)
					keyPayload, err := json.Marshal(key)
					mustWork(t, err)
					entries := map[vault.EntryID]vault.Entry{
						accessKeyID:          {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, accessKey)},
						workspaceAccessKeyID: {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, workspaceAccessKey)},
						providerKeyID:        {Type: vault.WorkspaceAPIKey, Value: providerPayload},
						otlpHeaderID:         {Type: vault.OTLPHeader, Value: headerPayload},
						otlpClientKeyID:      {Type: vault.OTLPClientKey, Value: keyPayload},
						unusedKeyID:          {Type: vault.OTLPHeader, Value: []byte("unreferenced-invalid-payload")},
					}
					if tc.name == "missing selected header" || !keepTelemetry {
						delete(entries, otlpHeaderID)
					}
					if tc.name == "mistyped selected client key" {
						entries[otlpClientKeyID] = vault.Entry{Type: vault.TLSPrivateKey, Value: key.KeyPEM}
					}
					var recipient *age.X25519Recipient
					if mode.identity != nil {
						recipient = mode.identity.Recipient()
						in.identity = strings.NewReader(mode.identity.String())
					}
					bundle := bootstrapTestBundle(t, vault.Binding{ScopeID: "roles-test", Roles: roles}, entries, recipient)
					source := bytes.NewReader(bundle)
					in.source = source
					ready, err := plan.preflight(in, nil)
					if tc.want != nil || tc.diagnostic != "" {
						if err == nil || tc.want != nil && !errors.Is(err, tc.want) || tc.diagnostic != "" && !strings.Contains(err.Error(), tc.diagnostic) || strings.Contains(err.Error(), forbiddenFile) || strings.Contains(err.Error(), otlpFixtureHeader) {
							t.Fatalf("expected sanitized telemetry rejection, got %v", err)
						}
						if ready.telemetry != nil || ready.workspace != nil || ready.access.clients != nil || ready.inboxDatabase != "" {
							t.Fatal("failed preflight returned activation inputs")
						}
						if strings.HasPrefix(tc.name, "ambient") && source.Len() != len(bundle) {
							t.Fatal("ambient options should fail before resolving any secret")
						}
					} else {
						mustWork(t, err)
						if ready.workspace == nil || ready.workspace.apiKey != providerFixtureKey || len(ready.access.clients) != 2 || ready.inboxDatabase != filepath.Join(dir, "state", "inbox.sqlite") {
							t.Fatal("preflight did not prepare all selected role inputs")
						}
						if keepTelemetry {
							otlp := ready.telemetry
							if otlp == nil || otlp.endpoints != [3]string{origin + "/v1/traces", origin + "/v1/metrics", ""} || otlp.headerName != "Authorization" || otlp.headerValue != otlpFixtureHeader {
								t.Fatal("expected only the explicitly selected destination and credential")
							}
							_, err := collectorCert.Leaf.Verify(x509.VerifyOptions{Roots: otlp.tls.RootCAs, DNSName: otlp.tls.ServerName})
							mustWork(t, err)
							if _, err := collectorCert.Leaf.Verify(x509.VerifyOptions{Roots: ready.access.clients[Inbox].RootCAs, DNSName: otlp.tls.ServerName}); err == nil || !otlp.tls.Certificates[0].Leaf.Equal(clientCert.Leaf) {
								t.Fatal("telemetry did not use its dedicated trust and client identity")
							}
							if strings.Contains(fmt.Sprintf("%#v %#v", ready, otlp), otlpFixtureHeader) {
								t.Fatal("ready settings formatting leaks collector credentials")
							}
						} else if ready.telemetry != nil || trust.Len() == 0 {
							t.Fatal("disabled telemetry consumed configured input despite being unselected")
						}
					}
					if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
						t.Fatalf("preflight touched SQLite storage: %v", err)
					}
				})
			}
		})
	}
	for _, ln := range []*net.TCPListener{access, provider, collector} {
		mustWork(t, ln.SetDeadline(time.Now().Add(15*time.Millisecond)))
		conn, err := ln.AcceptTCP()
		if err == nil {
			_ = conn.Close()
			t.Fatal("offline preflight attempted a service connection")
		}
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("unexpected dial tripwire error: %v", err)
		}
	}
}
