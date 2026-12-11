package app

import (
	"fmt"
	"strings"
	"testing"
)

func TestBootstrapManifestRejectsCrossRoleAccessInputs(t *testing.T) {
	const splitSource = `{"source":"age","path":"bundle/vault.age","unlock":"identity","identity_path":"key/identity.age"}`
	split := workspaceBootstrapDocument(t, []string{"inbox", "workspace"}, "127.0.0.1:8080", "tls://access.test:443", "https://sandbox.test", splitSource)
	local := fmt.Sprintf(`{"version":1,"scope_id":"authority-only","roles":["access"],"listeners":{"grpc":"127.0.0.1:8080"},
	  "access":{"authority_id":%q,"database":{"driver":"sqlite","data_dir":"state"}},"secrets":%s}`, testAuthorityID, splitSource)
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
		{"local cannot null out an unselected role", local, `"secrets":`, `"workspace":null,"secrets":`},
		{"split cannot specify Access store", split, `"authority_id":`, `"database":{"driver":"sqlite","data_dir":"second"},"authority_id":`},
		{"split cannot null out Access store", split, `"authority_id":`, `"database":null,"authority_id":`},
		{"split cannot substitute unselected client", split, `"workspace":{"cert":`, `"access":{"cert":`},
		{"split cannot duplicate client map key", split, `"workspace":{"cert":`, `"inb\u006fx":{"cert":`},
		{"split clients have distinct refs", split, string(workspaceAccessKeyID), string(accessKeyID)},
		{"wrong authority ID representation", split, testAuthorityID, sentinel},
		{"no Access bearer provisioning in manifest", split, `"authority_id":`, `"token":"` + sentinel + `","authority_id":`},
		{"no manifest self-attested SID", split, `"unlock":"identity"`, `"daemon_sid":"` + sentinel + `","unlock":"identity"`},
		{"cannot clean a ciphertext alias", split, `bundle/vault.age`, `bundle/../bundle/vault.age`},
		{"cannot clean an identity alias", split, `key/identity.age`, `./key/identity.age`},
		{"ciphertext locators name a file", split, `bundle/vault.age`, `bundle/vault.age\\`},
		{"identity locators name a file", split, `key/identity.age`, `key/identity.age/`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Replace(tc.manifest, tc.from, tc.to, 1)
			if input == tc.manifest {
				t.Fatal("fixture did not mutate the target field")
			}
			_, err := parseBootstrapManifest([]byte(input), dir)
			if bootstrapFailureCategory(err) != "manifest-invalid" || strings.Contains(err.Error(), sentinel) {
				t.Fatal("expected a sanitized manifest-invalid rejection")
			}
		})
	}
}
