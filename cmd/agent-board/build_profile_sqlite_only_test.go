//go:build sqlite_only

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config/configtest"
)

func TestSQLiteOnlyRejectsOmittedFeatures(t *testing.T) {
	const sqlite = `{"driver":"sqlite","data_dir":"state"}`
	for _, tc := range []struct {
		name, database, telemetry, diagnostic string
	}{
		{
			name: "postgres", database: `{"driver":"postgres","server":{"target":{"host":"database.example","port":5432,"user":"service","database":"access","tls_name":"database.example"},"ca":"missing-ca.pem","password_file":"missing-password.json"}}`,
			diagnostic: "server-database-not-in-build-use-full-build",
		},
		{
			name: "mysql", database: `{"driver":"mysql","server":{"target":{"host":"database.example","port":3306,"user":"service","database":"access","tls_name":"database.example"},"ca":"missing-ca.pem","password_file":"missing-password.json"}}`,
			diagnostic: "server-database-not-in-build-use-full-build",
		},
		{
			name: "otlp", database: sqlite, telemetry: `,"telemetry":{"origin":"https://collector.example","signals":["traces","metrics","logs"],"ca":"missing-ca.pem"}`,
			diagnostic: "otlp-not-in-build-use-full-build",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "deployment.json")
			document := fmt.Sprintf(`{"version":1,"roles":["access"],"listeners":{"grpc":"127.0.0.1:0","tls":{"cert":"missing-cert.pem","key_file":"missing-key.json"}},"access":{"authority_id":%q,"database":%s}%s}`, configtest.TestAuthorityID, tc.database, tc.telemetry)
			if err := os.WriteFile(path, []byte(document), 0o600); err != nil {
				t.Fatal(err)
			}
			args := []string{"--manifest", path}
			var out, diag bytes.Buffer
			if code := runConfigCommand(append([]string{"check"}, args...), &out, &diag); code != 2 || out.Len() != 0 || diag.String() != "config check: "+tc.diagnostic+"\n" {
				t.Fatalf("config check: exit=%d, stdout=%q, stderr=%q", code, out.String(), diag.String())
			}
			out.Reset()
			diag.Reset()
			if code := runStartCommand(t.Context(), args, &out, &diag); code != 2 || out.Len() != 0 || diag.String() != "start: "+tc.diagnostic+"\n" {
				t.Fatalf("start: exit=%d, stdout=%q, stderr=%q", code, out.String(), diag.String())
			}
			if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
				t.Fatalf("omitted feature touched SQLite state: %v", err)
			}
		})
	}
}
