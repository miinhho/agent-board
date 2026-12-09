package app

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigCheckDoesNotBindOrCreateStorage(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	mustWork(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	root := t.TempDir()
	configPath := filepath.Join(root, "services.json")
	write := func(config string) {
		t.Helper()
		mustWork(t, os.WriteFile(configPath, []byte(config), 0o600))
	}
	check := Config{Role: Inbox, Listen: listener.Addr().String(), ConfigFile: configPath, Check: true}
	token := strings.Repeat("s", 32)
	base := fmt.Sprintf(`{"data_dir":"sqlite/new","credentials":[{"token":%q,"principal":{"kind":"user","subject_id":"reader"}}],"namespaces":{"red":{"members":[{"kind":"user","subject_id":"reader"}]}},"inbox":{}}`, token)
	write(base)
	mustWork(t, Run(check))
	if _, err := os.Stat(filepath.Join(root, "sqlite")); !os.IsNotExist(err) {
		t.Fatalf("config check touched storage: %v", err)
	}
	for _, tc := range []struct{ name, config string }{
		{"duplicate_role", strings.TrimSuffix(base, "}") + `,"InBoX":{}}`},
		{"duplicate_token_key", strings.Replace(base, `"token":`, `"TOKEN":"different","token":`, 1)},
		{"legacy_principal", strings.Replace(base, `"kind":"user","subject_id":"reader"`, `"kind":"user","subject_id":"reader","TenantID":"red"`, 1)},
		{"bad_duration", strings.Replace(base, `"inbox":{}`, fmt.Sprintf(`"inbox":{"lease_duration":%q}`, token), 1)},
		{"bad_dsn", strings.Replace(base, `"inbox":{}`, fmt.Sprintf(`"inbox":{"database":{"driver":"postgres","dsn":%q}}`, "postgres://user:"+token+"@["), 1)},
		{"trailing_object", base + `{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write(tc.config)
			err := Run(check)
			if err == nil || strings.Contains(err.Error(), token) {
				t.Fatalf("invalid configuration passed or leaked credentials: %v", err)
			}
			if _, err := os.Stat(filepath.Join(root, "sqlite")); !os.IsNotExist(err) {
				t.Fatalf("invalid configuration touched storage: %v", err)
			}
		})
	}
}
