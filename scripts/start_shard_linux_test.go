package scripts_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestSQLiteShardGuard(t *testing.T) {
	for _, dep := range []string{"jq", "flock"} {
		if _, err := exec.LookPath(dep); err != nil {
			t.Skipf("SQLite shard guard requires %s", dep)
		}
	}
	for _, tc := range []struct {
		name   string
		roles  string
		reject bool
	}{
		{"default", `"inbox":{}`, false},
		{"explicit-sqlite", `"inbox":{"database":{"driver":"sqlite"}}`, false},
		{"mixed", `"inbox":{},"gateway":{"database":{"driver":"mysql"}}`, false},
		{"server", `"inbox":{"database":{"driver":"postgres"}}`, true},
		{"merged-objects", `"inbox":{"database":{"driver":"mysql"}},"inbox":{}`, true},
		{"folded-json-keys", `"InBoX":{"Databaſe":{"Driver":"mysql"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, ".agent-board-shard"), []byte("test"), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg := filepath.Join(dir, "service.json")
			if err := os.WriteFile(cfg, fmt.Appendf(nil, `{"data_dir":%q,%s}`, dir, tc.roles), 0o600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "sh", "start-shard.sh", "new", "inbox", cfg, "test", "127.0.0.1:0")
			cmd.Env = append(os.Environ(), "AGENT_BOARD_BINARY=/bin/echo")
			out, err := cmd.CombinedOutput()
			if tc.reject {
				if err == nil || !strings.Contains(string(out), "SQLite shard guard cannot start a server-backed role") {
					t.Fatalf("server-backed role was not rejected by the guard: %s (%v)", out, err)
				}
			} else if err != nil || !strings.Contains(string(out), "-role inbox -listen 127.0.0.1:0 -config /proc/self/fd/8") {
				t.Fatalf("guard did not launch the selected SQLite role: %s (%v)", out, err)
			}
		})
	}
}
