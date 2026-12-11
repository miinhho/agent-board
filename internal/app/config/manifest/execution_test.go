package manifest

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestBootstrapInstalledExecutionCredentialBinding(t *testing.T) {
	dir := t.TempDir()
	const file = "worker.json"
	const token = "test_fixture_never_show_this_bearer"
	scope := config.WorkloadScope{Namespace: "red", WorkloadID: "worker-a", Purpose: config.ExecutionLaunchPurpose}
	enrollment := bootstrapWorkloadCredential{Scope: scope, BearerFile: file}
	manifest := bootstrapExecutionManifest{Database: bootstrapDatabase{Driver: "sqlite", DataDir: "state"},
		Credentials: []bootstrapWorkloadCredential{enrollment}}
	mustWork(t, manifest.validate(dir, true, false))
	for _, tc := range []struct {
		name   string
		modify func(*bootstrapWorkloadBearer)
		want   bool
	}{
		{name: "enrolled", want: true},
		{name: "wrong namespace", modify: func(b *bootstrapWorkloadBearer) { b.Scope.Namespace = "blue" }},
		{name: "wrong Workload", modify: func(b *bootstrapWorkloadBearer) { b.Scope.WorkloadID = "worker-b" }},
		{name: "wrong purpose", modify: func(b *bootstrapWorkloadBearer) { b.Scope.Purpose = config.ExecutionInboxPurpose }},
		{name: "wrong authority", modify: func(b *bootstrapWorkloadBearer) { b.AuthorityID = "other" }},
		{name: "wrong type"}, {name: "missing file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bearer := bootstrapWorkloadBearer{Scope: scope, AuthorityID: testAuthorityID, Bearer: token}
			if tc.modify != nil {
				tc.modify(&bearer)
			}
			content, err := json.Marshal(bearer)
			mustWork(t, err)
			if tc.name == "wrong type" {
				content = []byte(`{"api_key":"not a bearer"}`)
			}
			if tc.name == "missing file" {
				mustWork(t, os.Remove(filepath.Join(dir, file)))
			} else {
				writeBootstrapFiles(t, dir, map[string][]byte{file: content})
			}
			ready, err := manifest.preflight(testAuthorityID, nil)
			if !tc.want {
				if err == nil || ready != nil || strings.Contains(err.Error(), token) {
					t.Fatalf("configuration should fail without disclosure: %v", err)
				}
				return
			}
			mustWork(t, err)
			if got := ready.Bearer(identity.Actor{Namespace: scope.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: scope.WorkloadID}}, scope.Purpose); got != token {
				t.Fatal("enrolled credential did not resolve")
			}
		})
	}
	manifest.Credentials = []bootstrapWorkloadCredential{enrollment, enrollment}
	if err := manifest.validate(dir, true, false); err == nil {
		t.Fatal("duplicate scoped credential accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
		t.Fatalf("credential preflight touched state: %v", err)
	}
}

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
