package manifest

import (
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
)

const (
	providerKeyFile    = "provider-key.json"
	providerFixtureKey = "synthetic-provider-key-never-log"
)

func workspaceBootstrapDocument(t *testing.T, roles []string, listen, access, origin string) string {
	t.Helper()
	selected, err := json.Marshal(roles)
	mustWork(t, err)
	var sections, peers, extra string
	clients := map[string]bootstrapKeyPair{}
	if slices.Contains(roles, "inbox") {
		sections += `"inbox":{"database":{"driver":"sqlite","data_dir":"state"}},`
		peers += fmt.Sprintf(`"address":%q,"ca":"trust/access.pem","inbox_server_cert":"inbox-peer.pem",`, access)
		clients["inbox"] = bootstrapKeyPair{Cert: "inbox-client.pem", KeyFile: accessKeyFile}
	}
	if slices.Contains(roles, "workspace") {
		sections += fmt.Sprintf(`"workspace":{"database":{"driver":"sqlite","data_dir":"workspace-state"},"create_limits":{"approved_images":["sandbox:test"],"max_ttl":"10m"},"provider":{"name":"opensandbox","origin":%q,"ca":"trust/provider.pem","execd_ca":"trust/execd.pem","api_key_file":%q}},`, origin, providerKeyFile)
		workPeer := access
		if slices.Contains(roles, "inbox") {
			workPeer = "tls://127.0.0.1:8444"
			extra = `,"workspace":{"grpc":"127.0.0.1:8081","tls":{"cert":"work-listener.pem","key_file":"work-listener-key.pem"}}`
		}
		peers += fmt.Sprintf(`"workspace_peer":{"address":%q,"ca":"trust/access.pem","server_cert":"trust/access-leaf.pem"},`, workPeer)
		clients["workspace"] = bootstrapKeyPair{Cert: "workspace-client.pem", KeyFile: workspaceAccessKeyFile}
	}
	clientConfig, err := json.Marshal(clients)
	mustWork(t, err)
	return fmt.Sprintf(`{"version":1,"roles":%s,"listeners":{"grpc":%q,"tls":{"cert":"listener.pem","key_file":%q}%s},%s"access":{"authority_id":%q,%s"clients":%s}}`, selected, listen, listenerKeyFile, extra, sections, testAuthorityID, peers, clientConfig)
}

// Public listener and peer leaves deliberately use distinct keys even under
// a common root: admission checks the parsed identity, not its filename.
func mixedTLSFiles(t *testing.T, ca tls.Certificate, issuer *ecdsa.PrivateKey) map[string][]byte {
	t.Helper()
	files := map[string][]byte{"trust/access.pem": []byte(bootstrapTestCertificatePEM(ca))}
	for i, pair := range []struct {
		cert, key string
		usage     x509.ExtKeyUsage
	}{
		{"listener.pem", listenerKeyFile, x509.ExtKeyUsageServerAuth}, {"work-listener.pem", "work-listener-key.pem", x509.ExtKeyUsageServerAuth},
		{"inbox-peer.pem", "", x509.ExtKeyUsageServerAuth}, {"trust/access-leaf.pem", "", x509.ExtKeyUsageServerAuth},
		{"inbox-client.pem", accessKeyFile, x509.ExtKeyUsageClientAuth}, {"workspace-client.pem", workspaceAccessKeyFile, x509.ExtKeyUsageClientAuth},
	} {
		cert, key := bootstrapTestCertificate(t, int64(100+i), ca.Leaf, issuer, pair.usage, "access.test")
		files[pair.cert] = []byte(bootstrapTestCertificatePEM(cert))
		if pair.key != "" {
			files[pair.key] = bootstrapTestKey(t, key)
		}
	}
	return files
}

func TestBootstrapWorkspaceManifestRejectsInvalidRoleTopology(t *testing.T) {
	dir := t.TempDir()
	baseline := workspaceBootstrapDocument(t, []string{"workspace", "inbox"}, "127.0.0.1:8080", "tls://access.test:443", "https://provider.test")
	for _, tc := range []struct{ name, from, to string }{
		{"missing selected section", `"inbox":{"database":{"driver":"sqlite","data_dir":"state"}},`, ``},
		{"unselected section", `["workspace","inbox"]`, `["inbox"]`},
		{"duplicate selected role", `["workspace","inbox"]`, `["workspace","workspace"]`},
		{"server-backed Workspace", `"workspace":{"database":{"driver":"sqlite"`, `"workspace":{"database":{"driver":"postgres"`},
		{"unknown provider", `"opensandbox"`, `"not-opensandbox"`},
		{"HTTP", `https://provider.test`, `http://provider.test`},
		{"path", `https://provider.test`, `https://provider.test/v1`},
		{"trailing slash", `https://provider.test`, `https://provider.test/`},
		{"userinfo", `https://provider.test`, `https://synthetic-provider-key-never-log@provider.test`},
		{"query", `https://provider.test`, `https://provider.test?token=synthetic-provider-key-never-log`},
		{"fragment", `https://provider.test`, `https://provider.test#`},
		{"invalid port", `https://provider.test`, `https://provider.test:65536`},
		{"legacy key ref", `"api_key_file"`, `"api_key_ref"`},
		{"raw credential", `"name":"opensandbox"`, `"name":"opensandbox","api_key":"synthetic-provider-key-never-log"`},
		{"no trust locator", `"ca":"trust/provider.pem",`, ``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(baseline, tc.from, tc.to, 1)
			if input == baseline {
				t.Fatal("fixture did not exercise replacement")
			}
			_, err := parseBootstrapManifest([]byte(input), dir)
			if !errors.Is(err, errBootstrapManifest) || strings.Contains(err.Error(), providerFixtureKey) {
				t.Fatalf("expected sanitized manifest rejection, got %v", err)
			}
		})
	}
}

func TestBootstrapManagedWorkspaceManifest(t *testing.T) {
	dir := t.TempDir()
	baseline := workspaceBootstrapDocument(t, []string{"workspace"}, "127.0.0.1:8080", "tls://access.test:443", "https://provider.test")
	_, err := parseBootstrapManifest([]byte(baseline), dir)
	mustWork(t, err)
	for _, tc := range []struct{ name, from, to string }{
		{"legacy defaults", `"create_limits"`, `"default_image":"sandbox:test","create_limits"`},
		{"missing execd roots", `,"execd_ca":"trust/execd.pem"`, ""},
		{"missing pinned decision leaf", `,"server_cert":"trust/access-leaf.pem"`, ""},
		{"legacy shared peer", `"workspace_peer":{"address":"tls://access.test:443","ca":"trust/access.pem","server_cert":"trust/access-leaf.pem"}`, `"address":"tls://access.test:443","ca":"trust/access.pem"`},
		{"fractional TTL", `"10m"`, `"60.5s"`},
		{"inactive command limit", `"max_ttl":"10m"`, `"max_ttl":"10m","max_command_ttl":"1m"`},
		{"zero decision port", `"tls://access.test:443"`, `"tls://access.test:0"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(baseline, tc.from, tc.to, 1)
			if input == baseline {
				t.Fatal("fixture did not exercise replacement")
			}
			_, err := parseBootstrapManifest([]byte(input), dir)
			if !errors.Is(err, errBootstrapManifest) {
				t.Fatalf("expected manifest rejection; got %v", err)
			}
		})
	}
	mixed := strings.Replace(baseline, `["workspace"]`, `["workspace","inbox"]`, 1)
	mixed = strings.Replace(mixed, `"access":{`, `"access":{"address":"tls://access.test:444","ca":"trust/inbox-access.pem","inbox_server_cert":"trust/inbox-access-leaf.pem",`, 1)
	mixed = strings.Replace(mixed, `"clients":{`, fmt.Sprintf(`"clients":{"inbox":{"cert":"inbox-client.pem","key_file":%q},`, accessKeyFile), 1)
	mixed = strings.Replace(mixed, `"workspace":{"database"`, `"inbox":{"database":{"driver":"sqlite","data_dir":"inbox-state"}},"workspace":{"database"`, 1)
	if _, err := parseBootstrapManifest([]byte(mixed), dir); !errors.Is(err, errBootstrapManifest) {
		t.Fatalf("combined split roles without secondary Workspace listener: %v", err)
	}
	extra := fmt.Sprintf(`"workspace":{"grpc":"127.0.0.1:8081","tls":{"cert":"workspace-secondary.pem","key_file":%q}},`, "f123456789abcdef0123456789abcdef")
	mixed = strings.Replace(mixed, `"listeners":{`, `"listeners":{`+extra, 1)
	_, err = parseBootstrapManifest([]byte(mixed), dir)
	mustWork(t, err)
	colliding := strings.Replace(mixed, `"127.0.0.1:8081"`, `"127.0.0.1:8080"`, 1)
	if _, err := parseBootstrapManifest([]byte(colliding), dir); !errors.Is(err, errBootstrapManifest) {
		t.Fatalf("combined roles with overlapping bind addresses: %v", err)
	}
}

func TestBootstrapWorkspacePreflightBindsCredentialAndSeparateTrustOffline(t *testing.T) {
	t.Setenv("OPEN_SANDBOX_API_KEY", "unrequested-synthetic-ambient-key")
	open := func() *net.TCPListener {
		t.Helper()
		ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		mustWork(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	bind, access, provider := open(), open(), open()
	origin := "https://" + provider.Addr().String()
	accessCA, accessCAKey := bootstrapTestCertificate(t, 1, nil, nil, 0)
	accessServer, _ := bootstrapTestCertificate(t, 2, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageServerAuth)
	accessClient, accessKey := bootstrapTestCertificate(t, 3, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageClientAuth)
	workspaceClient, workspaceKey := bootstrapTestCertificate(t, 6, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageClientAuth)
	providerCA, providerCAKey := bootstrapTestCertificate(t, 4, nil, nil, 0)
	providerServer, _ := bootstrapTestCertificate(t, 5, providerCA.Leaf, providerCAKey, x509.ExtKeyUsageServerAuth)
	providerCAInput := bootstrapTestCertificatePEM(providerCA)
	execdCA, execdCAKey := bootstrapTestCertificate(t, 10, nil, nil, 0)
	execdServer, _ := bootstrapTestCertificate(t, 11, execdCA.Leaf, execdCAKey, x509.ExtKeyUsageServerAuth)
	listener, listenerKey := bootstrapTestCertificate(t, 7, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageServerAuth)
	secondary, secondaryKey := bootstrapTestCertificate(t, 8, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageServerAuth)
	workPeer, _ := bootstrapTestCertificate(t, 9, accessCA.Leaf, accessCAKey, x509.ExtKeyUsageServerAuth)
	for _, tc := range []struct {
		name    string
		roles   []string
		want    error
		message string
	}{
		{name: "both roles", roles: []string{"workspace", "inbox"}},
		{name: "only Workspace", roles: []string{"workspace"}},
		{name: "only Inbox", roles: []string{"inbox"}},
		{name: "absent file", want: errFile},
		{name: "unbound payload", message: "invalid API key payload"},
		{name: "duplicate payload origin", message: "invalid API key payload"},
		{name: "invalid header value", message: "invalid API key payload"},
		{name: "different authority", message: "API key origin does not match"},
		{name: "not the exact origin", message: "API key origin does not match"},
		{name: "missing provider trust", message: "CA: cannot read deployment file"},
		{name: "invalid provider trust before valid CA", message: "CA: invalid certificate bundle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			roles := tc.roles
			if roles == nil {
				roles = []string{"workspace", "inbox"}
			}
			dir := t.TempDir()
			plan, err := parseBootstrapManifest([]byte(workspaceBootstrapDocument(t, roles, bind.Addr().String(), "tls://"+access.Addr().String(), origin)), dir)
			mustWork(t, err)
			wantWorkspace := slices.Contains(roles, "workspace")

			credential := func(at, key string) []byte {
				payload, err := json.Marshal(map[string]string{"origin": at, "api_key": key})
				mustWork(t, err)
				return payload
			}
			files := map[string][]byte{
				"listener.pem": []byte(bootstrapTestCertificatePEM(listener)), listenerKeyFile: bootstrapTestKey(t, listenerKey),
				"inbox-peer.pem": []byte(bootstrapTestCertificatePEM(accessServer)), "trust/access-leaf.pem": []byte(bootstrapTestCertificatePEM(workPeer)),
				"trust/access.pem": []byte(bootstrapTestCertificatePEM(accessCA)), "inbox-client.pem": []byte(bootstrapTestCertificatePEM(accessClient)), accessKeyFile: bootstrapTestKey(t, accessKey),
				"workspace-client.pem": []byte(bootstrapTestCertificatePEM(workspaceClient)), workspaceAccessKeyFile: bootstrapTestKey(t, workspaceKey),
				"work-listener.pem": []byte(bootstrapTestCertificatePEM(secondary)), "work-listener-key.pem": bootstrapTestKey(t, secondaryKey),
				"trust/provider.pem": []byte(providerCAInput), "trust/execd.pem": []byte(bootstrapTestCertificatePEM(execdCA)), providerKeyFile: credential(origin, providerFixtureKey),
			}
			switch tc.name {
			case "only Inbox", "unbound payload":
				files[providerKeyFile] = []byte(providerFixtureKey)
			case "absent file":
				delete(files, providerKeyFile)
			case "duplicate payload origin":
				files[providerKeyFile] = []byte(fmt.Sprintf(`{"origin":"https://different.test","orig\u0069n":%q,"api_key":%q}`, origin, providerFixtureKey))
			case "invalid header value":
				files[providerKeyFile] = credential(origin, providerFixtureKey+"\r\nOther: header")
			case "different authority":
				files[providerKeyFile] = credential("https://"+access.Addr().String(), providerFixtureKey)
			case "not the exact origin":
				files[providerKeyFile] = credential(origin+"/", providerFixtureKey)
			case "missing provider trust":
				delete(files, "trust/provider.pem")
			case "invalid provider trust before valid CA":
				files["trust/provider.pem"] = []byte("-----BEGIN CERTIFICATE-----\n" + providerFixtureKey + "\n-----END CERTIFICATE-----\n" + providerCAInput)
			}
			writeBootstrapFiles(t, dir, files)
			ready, err := plan.preflight()
			if tc.want != nil || tc.message != "" {
				if err == nil || tc.want != nil && !errors.Is(err, tc.want) || tc.message != "" && !strings.Contains(err.Error(), tc.message) || strings.Contains(err.Error(), providerFixtureKey) {
					t.Fatalf("expected a sanitized preflight rejection, got %v", err)
				}
				if ready.WorkspaceProvider.APIKey != "" || ready.WorkspaceLimits != nil || ready.Access.Clients != nil || ready.Databases[config.Inbox].Selected() {
					t.Fatal("preflight returned partially prepared settings after rejection")
				}
			} else {
				mustWork(t, err)
				if len(ready.Access.Clients) != len(roles) {
					t.Fatal("preflight prepared a client outside the selected split roles")
				}
				if !slices.Contains(roles, "inbox") && ready.Databases[config.Inbox].Selected() || slices.Contains(roles, "inbox") && ready.Databases[config.Inbox].SQLite != filepath.Join(dir, "state", "inbox.sqlite") {
					t.Fatal("preflight prepared a store outside the selected Inbox scope")
				}
				if !wantWorkspace {
					if ready.WorkspaceProvider.URL != "" || ready.WorkspaceLimits != nil {
						t.Fatal("Inbox-only preflight consumed provider inputs")
					}
				} else {
					work := ready.WorkspaceProvider
					if ready.Databases[config.Workspace].SQLite != filepath.Join(dir, "workspace-state", "workspace.sqlite") || ready.WorkspaceLimits == nil || work.URL != origin || work.APIKey != providerFixtureKey || work.TLS == nil {
						t.Fatal("expected managed Workspace and destination-bound credential")
					}
					if limits := ready.WorkspaceLimits; limits.MaxTTL != 10*time.Minute || limits.ApprovedCommandMaxTTL != 10*time.Minute || !slices.Equal(limits.ApprovedImages, []string{"sandbox:test"}) {
						t.Fatalf("unexpected managed Workspace creation limits: %+v", limits)
					}
					if strings.Contains(fmt.Sprintf("%#v %#v", ready, ready.Deployment), providerFixtureKey) {
						t.Fatal("ready settings formatting leaks provider credentials")
					}
					accessTLS := ready.Access.Clients[config.Workspace]
					for _, spec := range []struct {
						own, foreign *x509.Certificate
						roots        *x509.CertPool
						name         string
					}{
						{providerServer.Leaf, execdServer.Leaf, work.TLS.LifecycleRootCAs, work.TLS.LifecycleServerName},
						{execdServer.Leaf, providerServer.Leaf, work.TLS.ExecdRootCAs, work.TLS.LifecycleServerName},
						{accessServer.Leaf, providerServer.Leaf, accessTLS.RootCAs, accessTLS.ServerName},
					} {
						options := x509.VerifyOptions{Roots: spec.roots, DNSName: spec.name}
						_, err := spec.own.Verify(options)
						mustWork(t, err)
						if _, err := spec.foreign.Verify(options); err == nil {
							t.Fatal("Access and OpenSandbox lifecycle/execd trust were not kept separate")
						}
					}
				}
			}
			if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
				t.Fatalf("preflight touched SQLite storage: %v", err)
			}
		})
	}
	for _, ln := range []*net.TCPListener{access, provider} {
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
