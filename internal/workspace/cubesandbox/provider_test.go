package cubesandbox

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/workspace"
)

func TestAmbiguousCreateRetainsOnlyDeletionAuthority(t *testing.T) {
	var creates, deletes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer control-key" {
			t.Error("missing control-plane credential")
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/sandboxes":
			creates.Add(1)
			var body struct {
				Template string `json:"templateID"`
				Timeout  int    `json:"timeout"`
				Network  struct {
					Public *bool `json:"allowPublicTraffic"`
				} `json:"network"`
				Internet  *bool `json:"allow_internet_access"`
				Lifecycle struct {
					OnTimeout string `json:"onTimeout"`
				} `json:"lifecycle"`
				Metadata map[string]string `json:"metadata"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body.Metadata[referenceKey] != "ws-1" {
				t.Error("missing workspace reference")
			}
			if body.Template != "template-1" || body.Timeout != 60 || body.Network.Public == nil || *body.Network.Public || body.Internet == nil || *body.Internet || body.Lifecycle.OnTimeout != "kill" {
				t.Error("create did not request a private isolated guest with finite idle timeout")
			}
			w.WriteHeader(http.StatusBadGateway)
		case r.Method == http.MethodGet && r.URL.Path == "/sandboxes":
			if r.URL.Query().Get("metadata") != referenceKey+"=ws-1" {
				t.Error("lookup did not filter by reference")
			}
			_ = json.NewEncoder(w).Encode([]info{{ID: "sandbox-1", Metadata: map[string]string{referenceKey: "ws-1"}}})
		case r.Method == http.MethodDelete && r.URL.Path == "/sandboxes/sandbox-1":
			deletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Error("unexpected CubeAPI call")
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	p, err := New(Config{URL: server.URL, APIKey: "control-key"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	_, err = p.Create(ctx, "ws-1", "template-1", time.Minute)
	if err == nil || errors.Is(err, workspace.ErrCreateRejected) {
		t.Fatal("ambiguous create returned a definite outcome")
	}
	_, err = p.Find(ctx, "ws-1")
	if !errors.Is(err, workspace.ErrCreateUnknown) {
		t.Fatal("metadata was treated as a usable binding")
	}
	found, err := p.FindForDeletion(ctx, "ws-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Run(ctx, found.ID, workspace.Command{Argv: []string{"/bin/true"}}); err == nil {
		t.Fatal("metadata alone authorized a command")
	}
	if err := p.Delete(ctx, found.ID); err != nil {
		t.Fatal(err)
	}
	if creates.Load() != 1 || deletes.Load() != 1 {
		t.Fatal("orphan cleanup duplicated or missed a mutation")
	}
}
func TestUnsafeCreationDeletedBeforeUse(t *testing.T) {
	for _, body := range []string{`{"sandboxID":"test-id","templateID":"tpl-immutable"}`, `{"sandboxID":"test-id","templateID":"other","trafficAccessToken":"credential"}`} {
		var deleted atomic.Bool
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodPost:
				_, _ = io.WriteString(w, body)
			case http.MethodDelete:
				deleted.Store(r.URL.Path == "/sandboxes/test-id")
				w.WriteHeader(http.StatusNoContent)
			default:
				t.Error("unexpected control operation")
			}
		}))
		p, err := New(Config{URL: server.URL, Templates: map[string]string{"pinned": "tpl-immutable"}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = p.Create(t.Context(), "ref", "pinned", time.Minute)
		server.Close()
		if err == nil || !deleted.Load() {
			t.Fatal("an unauthenticated or wrong-template guest was left available")
		}
	}
}

func TestMappedTemplateCannotBeMovableAlias(t *testing.T) {
	_, err := New(Config{URL: "https://cube.example", Templates: map[string]string{"image": "python-runtime"}})
	if err == nil {
		t.Fatal("accepted a movable alias as the source of an approved image")
	}
}

func TestRunDistinguishesGoneSandboxFromCommandFailure(t *testing.T) {
	for _, gone := range []bool{false, true} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/process.Process/Start":
				w.Header().Set("Content-Type", "application/connect+json")
				envelope(w, 2, `{"error":{"code":"not_found","message":"executable missing"}}`)
			case "/sandboxes/machine":
				if gone {
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(info{ID: "machine", State: "running", EndAt: time.Now().Add(time.Minute)})
			default:
				t.Error("unexpected lookup")
			}
		}))
		p, err := New(Config{URL: server.URL, ProxyURL: server.URL})
		if err != nil {
			t.Fatal(err)
		}
		_, err = p.Run(t.Context(), binding{ID: "machine", Token: "private"}.opaque(), workspace.Command{Argv: []string{"missing"}})
		server.Close()
		if err == nil || errors.Is(err, workspace.ErrNotFound) != gone {
			t.Fatalf("sandbox gone=%t: %v", gone, err)
		}
	}
}
