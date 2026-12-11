package app

import (
	"crypto/sha256"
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

	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/windows"
)

func TestBootstrapWindowsNativePreflight(t *testing.T) {
	open := func() *net.TCPListener {
		t.Helper()
		ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		mustWork(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	bind, access, provider := open(), open(), open()
	providerOrigin := "https://" + provider.Addr().String()
	ca, signer := bootstrapTestCertificate(t, 1, nil, nil, 0)
	listener, listenerKey := bootstrapTestCertificate(t, 2, ca.Leaf, signer, x509.ExtKeyUsageServerAuth)
	inboxClient, inboxKey := bootstrapTestCertificate(t, 3, ca.Leaf, signer, x509.ExtKeyUsageClientAuth)
	workspaceClient, workspaceKey := bootstrapTestCertificate(t, 4, ca.Leaf, signer, x509.ExtKeyUsageClientAuth)
	unlock := bootstrapTestIdentity(t)
	wrongIdentity := bootstrapTestIdentity(t)
	const selectedPair = `{"source":"age","path":"bundle/vault.age","unlock":"identity","identity_path":"key/identity.age"}`
	const sentinel = "synthetic-native-secret-never-print"

	for _, tc := range []struct {
		name     string
		joined   bool
		category string
	}{
		{name: "joined Access and Inbox", joined: true},
		{name: "split Access with two clients"},
		{name: "joined missing listener key", joined: true, category: "secret-reference"},
		{name: "missing Workspace client key", category: "secret-reference"},
		{name: "mistyped Workspace client key", category: "secret-reference"},
		{name: "missing provider key", category: "secret-reference"},
		{name: "wrong snapshot scope", category: "secret-binding"},
		{name: "wrong snapshot role set", category: "secret-binding"},
		{name: "wrong immutable identity", category: "secret-unlock"},
		{name: "missing ciphertext leaf", category: "secret-custody"},
		{name: "untrusted SID tuple", category: "secret-custody"},
		{name: "two refs to one Access identity", category: "preflight-input"},
		{name: "mounted custody unqualified", category: "source-unsupported"},
		{name: "passphrase custody unqualified", category: "source-unsupported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, custody := newBootstrapWindowsCustody(t)
			roles := []string{"inbox", "workspace"}
			scope := "roles-test"
			manifest := workspaceBootstrapDocument(t, roles, bind.Addr().String(), "tls://"+access.Addr().String(), providerOrigin, selectedPair)
			if tc.joined {
				roles, scope = []string{"access", "inbox"}, "local-join-test"
				manifest = fmt.Sprintf(`{"version":1,"scope_id":%q,"roles":["access","inbox"],
				  "listeners":{"grpc":%q,"tls":{"cert":"public.pem","key_ref":{"id":%q,"type":"tls_private_key"}}},
				  "access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"state"}},
				  "inbox":{"database":{"driver":"sqlite","data_dir":"state"}},"secrets":%s}`,
					scope, bind.Addr().String(), listenerKeyID, testAuthorityID, selectedPair)
			}
			switch tc.name {
			case "mounted custody unqualified":
				manifest = strings.Replace(manifest, selectedPair, `{"source":"mounted","path":"bundle/vault.age"}`, 1)
			case "passphrase custody unqualified":
				manifest = strings.Replace(manifest, selectedPair, `{"source":"age","path":"bundle/vault.age","unlock":"passphrase"}`, 1)
			}
			plan, err := parseBootstrapManifest([]byte(manifest), root)
			mustWork(t, err)

			var entries map[vault.EntryID]vault.Entry
			if tc.joined {
				entries = map[vault.EntryID]vault.Entry{
					listenerKeyID: {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, listenerKey)},
				}
			} else {
				providerPayload, err := json.Marshal(map[string]string{"origin": providerOrigin, "api_key": sentinel})
				mustWork(t, err)
				entries = map[vault.EntryID]vault.Entry{
					accessKeyID:          {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, inboxKey)},
					workspaceAccessKeyID: {Type: vault.TLSPrivateKey, Value: bootstrapTestKey(t, workspaceKey)},
					providerKeyID:        {Type: vault.WorkspaceAPIKey, Value: providerPayload},
				}
			}
			binding := vault.Binding{ScopeID: scope, Roles: roles}
			caInput := strings.NewReader(bootstrapTestCertificatePEM(ca))
			inboxInput := strings.NewReader(bootstrapTestCertificatePEM(inboxClient))
			in := bootstrapInputs{
				listenerCert: strings.NewReader(bootstrapTestCertificatePEM(listener)),
				accessCA:     caInput,
				accessCerts: map[Role]io.Reader{
					Inbox: inboxInput, Workspace: strings.NewReader(bootstrapTestCertificatePEM(workspaceClient)),
				},
				providerCA: strings.NewReader(bootstrapTestCertificatePEM(ca)),
			}
			identity := unlock
			switch tc.name {
			case "joined missing listener key":
				delete(entries, listenerKeyID)
			case "missing Workspace client key":
				delete(entries, workspaceAccessKeyID)
			case "mistyped Workspace client key":
				entries[workspaceAccessKeyID] = vault.Entry{Type: vault.WorkloadBearer, Value: []byte(sentinel)}
			case "missing provider key":
				delete(entries, providerKeyID)
			case "wrong snapshot scope":
				binding.ScopeID = "another-service"
			case "wrong snapshot role set":
				binding.Roles = []string{"inbox"}
			case "wrong immutable identity":
				identity = wrongIdentity
			case "untrusted SID tuple":
				custody.DaemonSID = custody.ProvisionerSID
			case "two refs to one Access identity":
				entries[workspaceAccessKeyID] = entries[accessKeyID]
				in.accessCerts[Workspace] = strings.NewReader(bootstrapTestCertificatePEM(inboxClient))
			}
			var pins vault.WindowsVaultPins
			if tc.category != "source-unsupported" {
				var ciphertext []byte
				if tc.name != "missing ciphertext leaf" {
					ciphertext = bootstrapTestBundle(t, binding, entries, unlock.Recipient())
					writeBootstrapWindowsFixture(t, filepath.Join(root, "bundle", "vault.age"), ciphertext, custody.ProvisionerSID)
				}
				key := []byte(identity.String())
				writeBootstrapWindowsFixture(t, filepath.Join(root, "key", "identity.age"), key, custody.CustodianSID)
				pins = vault.NewWindowsVaultPins(sha256.Sum256(ciphertext), sha256.Sum256(key))
			}

			var ready bootstrapReady
			snapshot, err := plan.readWindowsNativeSnapshot(custody, pins)
			if err == nil {
				ready, err = plan.preflightSnapshot(in, snapshot)
			}
			if tc.category != "" {
				if got := bootstrapFailureCategory(err); got != tc.category || strings.Contains(err.Error(), sentinel) || strings.Contains(err.Error(), root) {
					t.Fatalf("expected sanitized %q terminal category, got %q", tc.category, got)
				}
				if ready.listenerTLS != nil || ready.access.clients != nil || ready.workspace != nil || ready.inboxDatabase != "" {
					t.Fatal("failed custody or preflight returned activation inputs")
				}
			} else {
				mustWork(t, err)
				if ready.access.authorityID != testAuthorityID || ready.inboxDatabase != filepath.Join(root, "state", "inbox.sqlite") {
					t.Fatal("prepared deployment did not retain the selected Inbox store and authority pin")
				}
				if tc.joined {
					if ready.access.database != filepath.Join(root, "state", "access.sqlite") || ready.access.target != "" || ready.access.clients != nil || caInput.Len() == 0 || inboxInput.Len() == 0 || !ready.listenerTLS.Certificates[0].Leaf.Equal(listener.Leaf) {
						t.Fatal("local Access needed remote inputs or failed to prepare the native listener key")
					}
				} else if ready.access.database != "" || ready.access.target != access.Addr().String() || len(ready.access.clients) != 2 || !ready.access.clients[Inbox].Certificates[0].Leaf.Equal(inboxClient.Leaf) || !ready.access.clients[Workspace].Certificates[0].Leaf.Equal(workspaceClient.Leaf) || ready.workspace.apiKey != sentinel {
					t.Fatal("split Access did not prepare the two separately selected client identities and provider key")
				}
			}
			if _, err := os.Stat(filepath.Join(root, "state")); !os.IsNotExist(err) {
				t.Fatalf("offline preflight touched SQLite state: %v", err)
			}
		})
	}
	for _, ln := range []*net.TCPListener{access, provider} {
		mustWork(t, ln.SetDeadline(time.Now().Add(15*time.Millisecond)))
		conn, err := ln.AcceptTCP()
		if err == nil {
			_ = conn.Close()
			t.Fatal("offline NTFS preflight attempted a service connection")
		}
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("unexpected connection tripwire error: %v", err)
		}
	}
}

// Use the same structural ACL fixture profile as #200. This does not run
// distinct custodian and daemon account tokens or change any existing ACLs.
const bootstrapFixtureDaemonSID = "S-1-5-80-1234-2345-3456-4567-5678"

func newBootstrapWindowsCustody(t *testing.T) (string, vault.WindowsCustody) {
	t.Helper()
	// The hosted gate supplies its reviewed system-volume root. Local tests
	// default to the profile unless the caller supplies a trusted fixture base.
	base, supplied := os.LookupEnv("AGENT_BOARD_WINDOWS_TEST_ROOT")
	if !supplied {
		home, err := os.UserHomeDir()
		mustWork(t, err)
		base = home
	} else if len(filepath.VolumeName(base)) != 2 || !filepath.IsAbs(base) || filepath.Clean(base) != base {
		t.Fatal("AGENT_BOARD_WINDOWS_TEST_ROOT must be a canonical absolute drive path")
	}
	root, err := os.MkdirTemp(base, "agent-board-bootstrap-test-")
	mustWork(t, err)
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove Windows bootstrap fixture: %v", err)
		}
	})
	sd, err := windows.GetNamedSecurityInfo(root, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	mustWork(t, err)
	sid, _, err := sd.Owner()
	mustWork(t, err)
	owner := sid.String()
	protectBootstrapFixture(t, root, owner)
	for _, name := range []string{"bundle", "key"} {
		path := filepath.Join(root, name)
		mustWork(t, os.Mkdir(path, 0700))
		protectBootstrapFixture(t, path, owner)
	}
	return root, vault.WindowsCustody{ProvisionerSID: owner, CustodianSID: owner, DaemonSID: bootstrapFixtureDaemonSID}
}

func writeBootstrapWindowsFixture(t *testing.T, path string, contents []byte, owner string) {
	t.Helper()
	mustWork(t, os.WriteFile(path, contents, 0600))
	protectBootstrapFixture(t, path, owner)
}

func protectBootstrapFixture(t *testing.T, path, owner string) {
	t.Helper()
	sddl := "D:P(A;OICI;FA;;;" + owner + ")(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FRFX;;;" + bootstrapFixtureDaemonSID + ")"
	sd, err := windows.SecurityDescriptorFromString(sddl)
	mustWork(t, err)
	acl, _, err := sd.DACL()
	mustWork(t, err)
	mustWork(t, windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil))
}
