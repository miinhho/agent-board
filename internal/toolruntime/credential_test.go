package toolruntime

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const fixtureToken = "synthetic-automation-read-catalog-credential"

func credentialProgram(t *testing.T, handler, path, destination string) (*Program, Binding, identity.Actor) {
	t.Helper()
	artifactPath := filepath.Join("testdata", "handler.wasm")
	b, err := os.ReadFile(artifactPath)
	if err != nil {
		t.Fatal(err)
	}
	actor := identity.Actor{Namespace: "test", Principal: identity.Principal{SubjectID: "reader", Kind: identity.User}}
	a := Artifact{Path: artifactPath, SHA256: fmt.Sprintf("%x", sha256.Sum256(b)), Runtime: HandlerRuntime, Handler: handler, Credential: "read"}
	binding := Binding{Namespace: actor.Namespace, CapabilityID: "catalog", CapabilityRevision: "v1", CommandID: "reader", CommandRevision: a.Revision()}
	g := Grant{Binding: binding, Subjects: []Subject{{User: actor.SubjectID}}, Destination: destination, TokenFile: path}
	prepared, err := PrepareRegistration(binding, a, map[string]Grant{"read": g}, time.Second, 4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	program, err := prepared.Activate(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := program.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return program, binding, actor
}

func TestCredentialReflectionBoundaries(t *testing.T) {
	file := filepath.Join(t.TempDir(), "automation.token")
	if err := os.WriteFile(file, []byte(fixtureToken), 0600); err != nil {
		t.Fatal(err)
	}
	reflected := fmt.Sprintf(`{"items":[{"\u0073%s":1}]}`, fixtureToken[1:])
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fixtureToken {
			t.Error("missing automation identity")
		}
		_, _ = io.WriteString(w, reflected)
	}))
	defer target.Close()
	// Probe discards the response. A result-only filter would let this invocation succeed.
	p, b, actor := credentialProgram(t, "probe", file, target.URL)
	if out, err := p.Invoke(t.Context(), b, actor, []byte(fmt.Sprintf(`{"url":%q}`, target.URL))); out != nil || !errors.Is(err, ErrDenied) {
		t.Fatalf("reflected JSON key reached guest: %v", err)
	}
	// Echo never asks the service. An ingress-only filter would return the credential.
	p, b, actor = credentialProgram(t, "echo", file, target.URL)
	if out, err := p.Invoke(t.Context(), b, actor, []byte(reflected)); out != nil || !errors.Is(err, ErrDenied) {
		t.Fatalf("reflected JSON key reached caller: %v", err)
	}
}
