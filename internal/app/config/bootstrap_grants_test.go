package config

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestBootstrapTrackedGrantFileBindsPurposeAndAuthority(t *testing.T) {
	dir := t.TempDir()
	g := bootstrapGrants{Run: "run.json", Stop: "stop.json"}
	if !g.plan(dir) {
		t.Fatal("invalid fixture")
	}
	payload := func(purpose, authority string, b byte) []byte {
		raw, err := json.Marshal(bootstrapGrantKey{AuthorityID: authority, Purpose: purpose, Key: bytes.Repeat([]byte{b}, 32)})
		mustWork(t, err)
		return raw
	}
	run, stop := payload("run", testAuthorityID, 1), payload("stop", testAuthorityID, 2)
	for _, tc := range []struct {
		name      string
		run, stop []byte
		want      bool
	}{
		{"matching", run, stop, true}, {"swapped files", stop, run, false}, {"different authority", payload("run", "different", 1), stop, false}, {"identical key material", run, payload("stop", testAuthorityID, 1), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeBootstrapFiles(t, dir, map[string][]byte{g.Run: tc.run, g.Stop: tc.stop})
			_, err := g.preflight(testAuthorityID)
			if (err == nil) != tc.want {
				t.Fatalf("grant file binding: %v", err)
			}
		})
	}
}
