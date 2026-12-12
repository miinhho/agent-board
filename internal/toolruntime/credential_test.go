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

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
)

const fixtureToken = "synthetic-automation-read-catalog-credential"

func credentialProgram(t *testing.T, handler, path, destination string) (catalog.Program, catalog.Binding, identity.Actor) {
	t.Helper()
	artifactPath := filepath.Join("testdata", "handler.wasm")
	b, err := os.ReadFile(artifactPath)
	if err != nil {
		t.Fatal(err)
	}
	actor := identity.Actor{Namespace: "test", Principal: identity.Principal{SubjectID: "reader", Kind: identity.User}}
	a := catalog.Artifact{Path: artifactPath, SHA256: fmt.Sprintf("%x", sha256.Sum256(b)), Runtime: catalog.HandlerRuntime, Handler: handler, Credential: "read"}
	binding := catalog.Binding{Namespace: actor.Namespace, CapabilityID: "catalog", CapabilityRevision: "v1", CommandID: "reader", CommandRevision: a.Revision()}
	g := catalog.Grant{Binding: binding, Subjects: []catalog.Subject{{User: actor.SubjectID}}, Destination: destination, TokenFile: path}
	prepared, err := catalog.PrepareRegistration(binding, a, map[string]catalog.Grant{"read": g}, time.Second, 4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	program, err := Activate(t.Context(), prepared, nil)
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
	if out, err := p.Invoke(t.Context(), b, actor, []byte(fmt.Sprintf(`{"url":%q}`, target.URL))); out != nil || !errors.Is(err, command.ErrRegisteredDenied) {
		t.Fatalf("reflected JSON key reached guest: %v", err)
	}
	// Echo never asks the service. An ingress-only filter would return the credential.
	p, b, actor = credentialProgram(t, "echo", file, target.URL)
	if out, err := p.Invoke(t.Context(), b, actor, []byte(reflected)); out != nil || !errors.Is(err, command.ErrRegisteredDenied) {
		t.Fatalf("reflected JSON key reached caller: %v", err)
	}
}
