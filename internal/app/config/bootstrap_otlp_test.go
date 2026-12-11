package config

import (
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	otlpFixtureHeader = "Bearer synthetic-only-collector-credential"
)

func TestBootstrapOTLPTraceSamplingValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ratio  float64
		signal string
		valid  bool
	}{
		{"off", 0, "traces", true},
		{"fraction", .25, "traces", true},
		{"all", 1, "traces", true},
		{"negative", -.1, "traces", false},
		{"overflow", 1.01, "traces", false},
		{"not a number", math.NaN(), "traces", false},
		{"infinity", math.Inf(1), "traces", false},
		{"metrics only", .25, "metrics", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := bootstrapOTLPManifest{Origin: "https://collector.example:443",
				Signals: []string{tc.signal}, CA: "collector.pem", TraceSampleRatio: &tc.ratio}
			plan, err := manifest.plan(t.TempDir())
			if tc.valid {
				mustWork(t, err)
				if plan.traceSampleRatio == nil || *plan.traceSampleRatio != tc.ratio {
					t.Fatal("plan did not retain the configured sample ratio")
				}
			} else if plan != nil || err == nil || !strings.Contains(err.Error(), "telemetry.trace_sample_ratio") {
				t.Fatalf("invalid sample ratio: %v", err)
			}
		})
	}
}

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
	providerCA, _ := bootstrapTestCertificate(t, 3, nil, nil, 0)
	collectorCA, collectorCAKey := bootstrapTestCertificate(t, 4, nil, nil, 0)
	collectorCert, _ := bootstrapTestCertificate(t, 5, collectorCA.Leaf, collectorCAKey, x509.ExtKeyUsageServerAuth)
	clientCert, clientKey := bootstrapTestCertificate(t, 6, collectorCA.Leaf, collectorCAKey, x509.ExtKeyUsageClientAuth)
	for _, tc := range []struct {
		name, diagnostic string
		want             error
	}{
		{name: "all selected credentials"},
		{name: "telemetry disabled"},
		{name: "missing selected header", want: ErrFile},
		{name: "mistyped selected client key", diagnostic: "invalid OTLP client key payload"},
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
			manifest := workspaceBootstrapDocument(t, roles, bind.Addr().String(), "tls://"+access.Addr().String(), providerOrigin)
			keepTelemetry := tc.name != "telemetry disabled"
			if keepTelemetry {
				manifest = strings.Replace(manifest, `"version":`, fmt.Sprintf(`"telemetry":{"origin":%q,"signals":["metrics","traces"],"ca":"collector.pem",
							"trace_sample_ratio":0.25,"header_file":"header.json","client_tls":{"cert":"collector-client.pem","key_file":"collector-key.json"}},"version":`, origin), 1)
			}
			plan, err := parseBootstrapManifest([]byte(manifest), dir)
			mustWork(t, err)
			if keepTelemetry && (plan.telemetry.ca != filepath.Join(dir, "collector.pem") || plan.telemetry.clientTLS.Cert != filepath.Join(dir, "collector-client.pem")) {
				t.Fatal("telemetry input locators did not use the deployment directory")
			}

			files := mixedTLSFiles(t, accessCA, accessCAKey)
			files["trust/provider.pem"] = []byte(bootstrapTestCertificatePEM(providerCA))
			files["trust/execd.pem"] = files["trust/provider.pem"]
			files["collector.pem"] = []byte(bootstrapTestCertificatePEM(collectorCA))
			files["collector-client.pem"] = []byte(bootstrapTestCertificatePEM(clientCert))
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
				files["collector.pem"] = []byte("-----BEGIN CERTIFICATE-----\nnot-valid-pem\n-----END CERTIFICATE-----\n" + bootstrapTestCertificatePEM(collectorCA))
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
			files[providerKeyFile] = providerPayload
			if tc.name != "missing selected header" && keepTelemetry {
				files["header.json"] = headerPayload
			}
			files["collector-key.json"] = keyPayload
			if tc.name == "mistyped selected client key" {
				files["collector-key.json"] = key.KeyPEM
			}
			if strings.HasPrefix(tc.name, "ambient") {
				delete(files, accessKeyFile)
			} // Ambient errors precede reading any credentials.
			if !keepTelemetry {
				delete(files, "collector.pem")
			}
			writeBootstrapFiles(t, dir, files)
			ready, err := plan.preflight()
			if tc.want != nil || tc.diagnostic != "" {
				if err == nil || tc.want != nil && !errors.Is(err, tc.want) || tc.diagnostic != "" && !strings.Contains(err.Error(), tc.diagnostic) || strings.Contains(err.Error(), forbiddenFile) || strings.Contains(err.Error(), otlpFixtureHeader) {
					t.Fatalf("expected sanitized telemetry rejection, got %v", err)
				}
				if ready.Telemetry != nil || ready.Workspace != nil || ready.Access.Clients != nil || ready.Databases[Inbox].Selected() {
					t.Fatal("failed preflight returned activation inputs")
				}
			} else {
				mustWork(t, err)
				if ready.Workspace == nil || ready.Workspace.APIKey != providerFixtureKey || len(ready.Access.Clients) != 2 || ready.Databases[Inbox].SQLite != filepath.Join(dir, "state", "inbox.sqlite") {
					t.Fatal("preflight did not prepare all selected role inputs")
				}
				if keepTelemetry {
					otlp := ready.Telemetry
					if otlp == nil || otlp.Endpoints != [3]string{origin + "/v1/traces", origin + "/v1/metrics", ""} || otlp.HeaderName != "Authorization" || otlp.HeaderValue != otlpFixtureHeader {
						t.Fatal("expected only the explicitly selected destination and credential")
					}
					if otlp.TraceSampleRatio == nil || *otlp.TraceSampleRatio != .25 {
						t.Fatal("explicit sampling did not survive offline preflight")
					}
					_, err := collectorCert.Leaf.Verify(x509.VerifyOptions{Roots: otlp.TLS.RootCAs, DNSName: otlp.TLS.ServerName})
					mustWork(t, err)
					if _, err := collectorCert.Leaf.Verify(x509.VerifyOptions{Roots: ready.Access.Clients[Inbox].RootCAs, DNSName: otlp.TLS.ServerName}); err == nil || !otlp.TLS.Certificates[0].Leaf.Equal(clientCert.Leaf) {
						t.Fatal("telemetry did not use its dedicated trust and client identity")
					}
					if strings.Contains(fmt.Sprintf("%#v %#v", ready, otlp), otlpFixtureHeader) {
						t.Fatal("ready settings formatting leaks collector credentials")
					}
				} else if ready.Telemetry != nil {
					t.Fatal("disabled telemetry consumed configured input despite being unselected")
				}
			}
			if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
				t.Fatalf("preflight touched SQLite storage: %v", err)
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
