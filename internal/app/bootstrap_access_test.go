package app

import (
	"fmt"
	"strings"
	"testing"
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
			if bootstrapFailureCategory(err) != "manifest-invalid" || strings.Contains(err.Error(), sentinel) {
				t.Fatal("expected a sanitized manifest-invalid rejection")
			}
		})
	}
}
