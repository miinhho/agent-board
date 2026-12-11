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
	"slices"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

const (
	providerKeyID      = vault.EntryID("3123456789abcdef0123456789abcdef")
	providerFixtureKey = "synthetic-provider-key-never-log"
)

func workspaceBootstrapDocument(t *testing.T, roles []string, listen, access, origin, source string) string {
	t.Helper()
	selected, err := json.Marshal(roles)
	mustWork(t, err)
	var roleSections string
	clients := map[string]bootstrapKeyPair{}
	if slices.Contains(roles, "inbox") {
		roleSections += `"inbox":{"database":{"driver":"sqlite","data_dir":"state"}},`
		clients["inbox"] = bootstrapKeyPair{Cert: "inbox-client.pem", KeyRef: vault.Ref{ID: accessKeyID, Type: vault.TLSPrivateKey}}
	}
	if slices.Contains(roles, "workspace") {
		roleSections += fmt.Sprintf(`"workspace":{"database":{"driver":"sqlite","data_dir":"state"},
		  "default_image":"sandbox:test","default_ttl":"2m","max_ttl":"10m",
		  "provider":{"name":"opensandbox","origin":%q,"ca":"trust/provider.pem","api_key_ref":{"id":%q,"type":"workspace_api_key"}}
		},`, origin, providerKeyID)
		clients["workspace"] = bootstrapKeyPair{Cert: "workspace-client.pem", KeyRef: vault.Ref{ID: workspaceAccessKeyID, Type: vault.TLSPrivateKey}}
	}
	clientConfig, err := json.Marshal(clients)
	mustWork(t, err)
	return fmt.Sprintf(`{
	  "version":1,"scope_id":"roles-test","roles":%s,
	  "listeners":{"grpc":%q},
	  "access":{"authority_id":%q,"address":%q,"ca":"trust/access.pem","clients":%s},
	  %s "secrets":%s
	}`, selected, listen, testAuthorityID, access, clientConfig, roleSections, source)
}

func TestBootstrapWorkspaceManifestRejectsInvalidRoleTopology(t *testing.T) {
	dir := t.TempDir()
	baseline := workspaceBootstrapDocument(t, []string{"workspace", "inbox"}, "127.0.0.1:8080", "tls://access.test:443", "https://provider.test", `{"source":"mounted","path":"bundle"}`)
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
		{"wrong kind of ref", `"workspace_api_key"`, `"workload_bearer"`},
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
	baseline := workspaceBootstrapDocument(t, []string{"workspace"}, "127.0.0.1:8080", "tls://access.test:443", "https://provider.test", `{"source":"mounted","path":"bundle"}`)
	baseline = strings.Replace(baseline, `"address":"tls://access.test:443","ca":"trust/access.pem"`,
		`"workspace_peer":{"address":"tls://access.test:443","ca":"trust/access.pem","server_cert":"trust/access-leaf.pem"}`, 1)
	baseline = strings.Replace(baseline, `"default_image":"sandbox:test","default_ttl":"2m","max_ttl":"10m"`,
		`"create_limits":{"approved_images":["sandbox:test"],"max_ttl":"10m"}`, 1)
	baseline = strings.Replace(baseline, `"ca":"trust/provider.pem"`, `"ca":"trust/provider.pem","execd_ca":"trust/execd.pem"`, 1)
	baseline = strings.Replace(baseline, `"grpc":"127.0.0.1:8080"`,
		fmt.Sprintf(`"grpc":"127.0.0.1:8080","tls":{"cert":"workspace.pem","key_ref":{"id":%q,"type":"tls_private_key"}}`, listenerKeyID), 1)
	plan, err := parseBootstrapManifest([]byte(baseline), dir)
	mustWork(t, err)
	mustWork(t, plan.validateInstalledListeners())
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
	mixed = strings.Replace(mixed, `"clients":{`, fmt.Sprintf(`"clients":{"inbox":{"cert":"inbox-client.pem","key_ref":{"id":%q,"type":"tls_private_key"}},`, accessKeyID), 1)
	mixed = strings.Replace(mixed, `"workspace":{"database"`, `"inbox":{"database":{"driver":"sqlite","data_dir":"inbox-state"}},"workspace":{"database"`, 1)
	if _, err := parseBootstrapManifest([]byte(mixed), dir); !errors.Is(err, errBootstrapManifest) {
		t.Fatalf("combined split roles without secondary Workspace listener: %v", err)
	}
	extra := fmt.Sprintf(`"workspace":{"grpc":"127.0.0.1:8081","tls":{"cert":"workspace-secondary.pem","key_ref":{"id":%q,"type":"tls_private_key"}}},`, "f123456789abcdef0123456789abcdef")
	mixed = strings.Replace(mixed, `"listeners":{`, `"listeners":{`+extra, 1)
	plan, err = parseBootstrapManifest([]byte(mixed), dir)
	mustWork(t, err)
	mustWork(t, plan.validateInstalledListeners())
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
	unlock := bootstrapTestIdentity(t)

	for _, mode := range []struct {
		name, source string
		identity     *age.X25519Identity
	}{
		{"mounted", `{"source":"mounted","path":"bundle"}`, nil},
		{"age", `{"source":"age","path":"bundle.age","unlock":"identity","identity_path":"custody/key.age"}`, unlock},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, tc := range []struct {
				name    string
				roles   []string
				want    error
				message string
			}{
				{name: "both roles", roles: []string{"workspace", "inbox"}},
				{name: "only Workspace", roles: []string{"workspace"}},
				{name: "only Inbox", roles: []string{"inbox"}},
				{name: "absent ref", want: vault.ErrEntryNotFound},
				{name: "wrong ref type", want: vault.ErrEntryType},
				{name: "wrong role set", want: vault.ErrBindingMismatch},
				{name: "unbound payload", message: "invalid API key payload"},
				{name: "duplicate payload origin", message: "invalid API key payload"},
				{name: "invalid header value", message: "invalid API key payload"},
				{name: "different authority", message: "API key origin does not match"},
				{name: "not the exact origin", message: "API key origin does not match"},
				{name: "missing provider trust", message: "CA: cannot read certificate input"},
				{name: "invalid provider trust before valid CA", message: "CA: invalid certificate bundle"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					roles := tc.roles
					if roles == nil {
						roles = []string{"workspace", "inbox"}
					}
					dir := t.TempDir()
					plan, err := parseBootstrapManifest([]byte(workspaceBootstrapDocument(t, roles, bind.Addr().String(), "tls://"+access.Addr().String(), origin, mode.source)), dir)
					mustWork(t, err)
					wantWorkspace := slices.Contains(roles, "workspace")
					if wantWorkspace && plan.workspace.ca != filepath.Join(dir, "trust", "provider.pem") {
						t.Fatal("provider trust was not resolved against manifest root")
					}

					credential := func(at, key string) vault.Entry {
						payload, err := json.Marshal(map[string]string{"origin": at, "api_key": key})
						mustWork(t, err)
						return vault.Entry{Type: vault.WorkspaceAPIKey, Value: payload}
					}
					entries := map[vault.EntryID]vault.Entry{
						accessKeyID:          {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, accessKey)},
						workspaceAccessKeyID: {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, workspaceKey)},
						providerKeyID:        credential(origin, providerFixtureKey),
						unusedKeyID:          {Type: vault.WorkspaceAPIKey, Value: []byte("unrelated-malformed-credential")},
						listenerKeyID:        credential(origin, "synthetic-other-credential-same-origin"),
					}
					binding := vault.Binding{ScopeID: "roles-test", Roles: roles}
					trust := strings.NewReader(providerCAInput)
					in := bootstrapInputs{
						accessCA: strings.NewReader(bootstrapTestCertificatePEM(accessCA)),
						accessCerts: map[Role]io.Reader{
							Inbox:     strings.NewReader(bootstrapTestCertificatePEM(accessClient)),
							Workspace: strings.NewReader(bootstrapTestCertificatePEM(workspaceClient)),
						},
						providerCA: trust,
					}
					switch tc.name {
					case "only Inbox", "unbound payload":
						entries[providerKeyID] = vault.Entry{Type: vault.WorkspaceAPIKey, Value: []byte(providerFixtureKey)}
					case "absent ref":
						delete(entries, providerKeyID)
					case "wrong ref type":
						entries[providerKeyID] = vault.Entry{Type: vault.WorkloadBearer, Value: []byte(providerFixtureKey)}
					case "wrong role set":
						binding.Roles = []string{"inbox"}
					case "duplicate payload origin":
						entries[providerKeyID] = vault.Entry{Type: vault.WorkspaceAPIKey, Value: []byte(fmt.Sprintf(`{"origin":"https://different.test","orig\u0069n":%q,"api_key":%q}`, origin, providerFixtureKey))}
					case "invalid header value":
						entries[providerKeyID] = credential(origin, providerFixtureKey+"\r\nOther: header")
					case "different authority":
						entries[providerKeyID] = credential("https://"+access.Addr().String(), providerFixtureKey)
					case "not the exact origin":
						entries[providerKeyID] = credential(origin+"/", providerFixtureKey)
					case "missing provider trust":
						in.providerCA = nil
					case "invalid provider trust before valid CA":
						in.providerCA = strings.NewReader("-----BEGIN CERTIFICATE-----\n" + providerFixtureKey + "\n-----END CERTIFICATE-----\n" + providerCAInput)
					}
					var recipient *age.X25519Recipient
					if mode.identity != nil {
						recipient = mode.identity.Recipient()
						in.identity = strings.NewReader(mode.identity.String())
					}
					in.source = bytes.NewReader(bootstrapTestBundle(t, binding, entries, recipient))
					ready, err := plan.preflight(in, nil)
					if tc.want != nil || tc.message != "" {
						if err == nil || tc.want != nil && !errors.Is(err, tc.want) || tc.message != "" && !strings.Contains(err.Error(), tc.message) || strings.Contains(err.Error(), providerFixtureKey) {
							t.Fatalf("expected a sanitized preflight rejection, got %v", err)
						}
						if ready.workspace != nil || ready.access.clients != nil || ready.databases[Inbox].selected() {
							t.Fatal("preflight returned partially prepared settings after rejection")
						}
					} else {
						mustWork(t, err)
						if len(ready.access.clients) != len(roles) {
							t.Fatal("preflight prepared a client outside the selected split roles")
						}
						if !slices.Contains(roles, "inbox") && ready.databases[Inbox].selected() || slices.Contains(roles, "inbox") && ready.databases[Inbox].sqlite != filepath.Join(dir, "state", "inbox.sqlite") {
							t.Fatal("preflight prepared a store outside the selected Inbox scope")
						}
						if !wantWorkspace {
							if ready.workspace != nil || trust.Len() != len(providerCAInput) {
								t.Fatal("Inbox-only preflight consumed provider inputs")
							}
						} else {
							work := ready.workspace
							if work == nil || ready.databases[Workspace].sqlite != filepath.Join(dir, "state", "workspace.sqlite") || work.limits != nil || work.origin != origin || work.apiKey != providerFixtureKey {
								t.Fatal("expected offline legacy Workspace and destination-bound credential, not managed policy")
							}
							if strings.Contains(fmt.Sprintf("%#v %#v", ready, work), providerFixtureKey) {
								t.Fatal("ready settings formatting leaks provider credentials")
							}
							accessTLS := ready.access.clients[Workspace]
							for _, spec := range []struct {
								own, foreign *x509.Certificate
								roots        *x509.CertPool
								name         string
							}{{providerServer.Leaf, accessServer.Leaf, work.tls.RootCAs, work.tls.ServerName}, {accessServer.Leaf, providerServer.Leaf, accessTLS.RootCAs, accessTLS.ServerName}} {
								options := x509.VerifyOptions{Roots: spec.roots, DNSName: spec.name}
								_, err := spec.own.Verify(options)
								mustWork(t, err)
								if _, err := spec.foreign.Verify(options); err == nil {
									t.Fatal("provider and Access unexpectedly shared trust")
								}
							}
						}
					}
					if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
						t.Fatalf("preflight touched SQLite storage: %v", err)
					}
				})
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
