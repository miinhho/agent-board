package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestBootstrapInstalledExecutionCredentialBinding(t *testing.T) {
	dir := t.TempDir()
	const file = "worker.json"
	const token = "test_fixture_never_show_this_bearer"
	scope := WorkloadScope{Namespace: "red", WorkloadID: "worker-a", Purpose: ExecutionLaunchPurpose}
	manifest := bootstrapExecutionManifest{Database: bootstrapDatabase{Driver: "sqlite", DataDir: "state"},
		Credentials: []bootstrapWorkloadCredential{{Scope: scope, BearerFile: file}}}
	plan, err := manifest.plan(dir, true, false)
	mustWork(t, err)
	for _, tc := range []struct {
		name   string
		modify func(*bootstrapWorkloadBearer)
		want   bool
	}{
		{name: "enrolled", want: true},
		{name: "wrong namespace", modify: func(b *bootstrapWorkloadBearer) { b.Scope.Namespace = "blue" }},
		{name: "wrong Workload", modify: func(b *bootstrapWorkloadBearer) { b.Scope.WorkloadID = "worker-b" }},
		{name: "wrong purpose", modify: func(b *bootstrapWorkloadBearer) { b.Scope.Purpose = ExecutionInboxPurpose }},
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
			ready, err := plan.preflight(testAuthorityID, nil)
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
	manifest.Credentials = append(manifest.Credentials, manifest.Credentials[0])
	if _, err := manifest.plan(dir, true, false); err == nil {
		t.Fatal("duplicate scoped credential accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
		t.Fatalf("credential preflight touched state: %v", err)
	}
}
