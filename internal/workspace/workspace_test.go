package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

const (
	providerID   = "provider-sandbox"
	providerKey  = "test-control-key"
	metadataKey  = "agent-board-workspace"
	lifecycleURL = "/v1/sandboxes"
	endpointURL  = lifecycleURL + "/" + providerID + "/endpoints/44772"
)

var (
	owner  = identity.Actor{Namespace: "west", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	policy = workspace.Config{DefaultImage: "ubuntu:test", AllowedImages: []string{"debian:test"}, DefaultTTL: time.Minute, MaxTTL: 10 * time.Minute}
)

func TestOwnerLifecycle(t *testing.T) {
	runWorkspaceStores(t, testOwnerLifecycle)
}

func testOwnerLifecycle(t *testing.T, db storeFixture) {
	ctx := t.Context()
	expiry := time.Now().UTC().Add(2 * time.Minute)
	command := workspace.Command{
		Argv: []string{"/bin/example", "a b", `; $(touch marker) ' "`, "first\nsecond", ""},
		Env:  map[string]string{"RUN_ID": "run-1", "ATTEMPT_ID": "attempt-1", "CHECKPOINT_JSON": `{"data":"$(literal)"}`},
	}
	var lifecycleCalls, commandCalls, deletionCalls atomic.Int32
	var provisionCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		lifecycleCalls.Add(1)
		provisionCalls.Add(1)
		readCreate(t, r, "debian:test", 120)
		writeSandbox(t, w, http.StatusCreated, "Pending", expiry)
	})
	mux.HandleFunc("GET "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
		lifecycleCalls.Add(1)
		checkControl(t, r)
		writeSandbox(t, w, http.StatusOK, "Running", expiry)
	})
	mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
		lifecycleCalls.Add(1)
		checkControl(t, r)
		if got := r.URL.Query().Get("use_server_proxy"); got != "false" {
			t.Errorf("endpoint proxy mode = %q, want false", got)
		}
		writeJSON(t, w, http.StatusOK, map[string]any{
			"endpoint": "http://" + r.Host + "/execd",
			"headers":  map[string]string{"X-Sandbox-Access": "test-sandbox-token"},
		})
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		commandCalls.Add(1)
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "" || r.Header.Get("X-Sandbox-Access") != "test-sandbox-token" {
			t.Error("direct execd did not receive only the sandbox-scoped credential")
		}
		var wire struct {
			Shell      string            `json:"command"`
			Argv       []string          `json:"argv"`
			Env        map[string]string `json:"envs"`
			Background bool              `json:"background"`
		}
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
			t.Errorf("decode command request: %v", err)
		}
		if wire.Shell != "" || wire.Background || !reflect.DeepEqual(wire.Argv, command.Argv) || !reflect.DeepEqual(wire.Env, command.Env) {
			t.Errorf("expected foreground literal command and environment, got %+v", wire)
		}
		writeEvent(t, w, `{"type":"error","error":{"ename":"CommandExecError","evalue":"exit status 17","exit_code":17}}`)
	})
	mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
		deletionCalls.Add(1)
		checkControl(t, r)
		w.WriteHeader(http.StatusNoContent)
	})
	provider := newProvider(t, mux)
	store, service := db.service(t, provider)

	_, err := service.Create(ctx, owner, workspace.CreateRequest{OperationID: "image", Image: "untrusted:latest"})
	requireError(t, err, workspace.ErrInvalidArgument)
	_, err = service.Create(ctx, owner, workspace.CreateRequest{OperationID: "ttl", TTL: policy.MaxTTL + time.Second})
	requireError(t, err, workspace.ErrInvalidArgument)
	req := workspace.CreateRequest{OperationID: "provision-café-名-🧪", Image: "debian:test", TTL: 2 * time.Minute}
	created, err := service.Create(ctx, owner, req)
	if err != nil || created.ID == "" || created.ID == providerID || created.State != "Pending" || !created.ExpiresAt.Equal(expiry) {
		t.Fatalf("create = %+v, %v", created, err)
	}
	if lifecycleCalls.Load() != 1 {
		t.Fatalf("expected exactly one provider call for allowed create, got %d", lifecycleCalls.Load())
	}
	closeWorkspace(t, store)
	store, service = db.service(t, provider)

	for _, wrong := range []struct {
		actor identity.Actor
		want  error
	}{
		{identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "bob"}}, workspace.ErrNotFound},
		{identity.Actor{Namespace: "east", Principal: owner.Principal}, workspace.ErrNotFound},
		{identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: owner.SubjectID}}, workspace.ErrUnauthorized},
		{identity.Actor{Namespace: "bad scope", Principal: owner.Principal}, workspace.ErrInvalidArgument},
		{identity.Actor{}, workspace.ErrUnauthorized},
	} {
		_, err = service.Get(ctx, wrong.actor, created.ID)
		requireError(t, err, wrong.want)
		_, err = service.Run(ctx, wrong.actor, created.ID, command)
		requireError(t, err, wrong.want)
		requireError(t, service.Delete(ctx, wrong.actor, created.ID), wrong.want)
	}
	for _, invalid := range []workspace.Command{
		{}, {Argv: []string{""}}, {Argv: []string{"cmd", "a\x00b"}},
		{Argv: []string{"cmd"}, Env: map[string]string{"UNSAFE=NAME": "value"}},
		{Argv: []string{"cmd"}, Env: map[string]string{"RUN_ID": "a\x00b"}},
	} {
		_, err = service.Run(ctx, owner, created.ID, invalid)
		requireError(t, err, workspace.ErrInvalidArgument)
	}
	if lifecycleCalls.Load() != 1 || commandCalls.Load() != 0 || deletionCalls.Load() != 0 {
		t.Fatal("unauthorized or invalid request reached OpenSandbox")
	}
	got, err := service.Get(ctx, owner, created.ID)
	if err != nil || got.State != "Running" || got.Image != "debian:test" || !got.ExpiresAt.Equal(expiry) {
		t.Fatalf("get after reopening database = %+v, %v", got, err)
	}
	replayed, err := service.Create(ctx, owner, req)
	if err != nil || replayed != got || replayed.ID != created.ID || provisionCalls.Load() != 1 {
		t.Fatalf("create replay after reopening database = %+v, %v; provider creates = %d", replayed, err, provisionCalls.Load())
	}
	t.Logf("Workspace Create and same-ID replay for %q: same workspace, %d provider create", req.OperationID, provisionCalls.Load())
	result, err := service.Run(ctx, owner, created.ID, command)
	if err != nil || result.ExitCode != 17 || commandCalls.Load() != 1 {
		t.Fatalf("run = %+v, %v; provider command calls = %d", result, err, commandCalls.Load())
	}
	if err := service.Delete(ctx, owner, created.ID); err != nil {
		t.Fatal(err)
	}
	if err := service.Delete(ctx, owner, created.ID); err != nil || deletionCalls.Load() != 1 {
		t.Fatalf("repeated delete: %v; provider deletions = %d", err, deletionCalls.Load())
	}
	lifecycleBeforeReopen := lifecycleCalls.Load()
	closeWorkspace(t, store)
	_, service = db.service(t, provider)
	_, err = service.Get(ctx, owner, created.ID)
	requireError(t, err, workspace.ErrNotFound)
	_, err = service.Run(ctx, owner, created.ID, command)
	requireError(t, err, workspace.ErrNotFound)
	requireError(t, service.Delete(ctx, owner, created.ID), nil)
	if commandCalls.Load() != 1 || deletionCalls.Load() != 1 {
		t.Fatal("deleted workspace reached the command or deletion endpoint after reopening")
	}
	_, err = service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrNotFound)
	if lifecycleCalls.Load() != lifecycleBeforeReopen {
		t.Fatalf("deleted reference reached provider: lifecycle calls = %d", lifecycleCalls.Load())
	}
}

func TestWorkspaceNamespaceIsolation(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := t.Context()
		expiry := time.Now().UTC().Add(5 * time.Minute)
		var creates, calls atomic.Int32
		mux := http.NewServeMux()
		mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
			var id string
			switch creates.Add(1) {
			case 1:
				readCreate(t, r, "debian:test", 120)
				id = "provider-west"
			case 2:
				readCreate(t, r, "ubuntu:test", 180)
				id = "provider-east"
			default:
				t.Error("replaying a create provisioned another sandbox")
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			writeJSON(t, w, http.StatusCreated, map[string]any{"id": id, "status": map[string]string{"state": "Running"}, "expiresAt": expiry})
		})
		mux.HandleFunc("GET "+lifecycleURL+"/{id}", func(w http.ResponseWriter, r *http.Request) {
			id := r.PathValue("id")
			writeJSON(t, w, http.StatusOK, map[string]any{"id": id, "status": map[string]string{"state": "Running"}, "expiresAt": expiry})
		})
		provider := newProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			mux.ServeHTTP(w, r)
		}))
		store, service := db.service(t, provider)
		east := identity.Actor{Namespace: "east", Principal: owner.Principal}
		westReq := workspace.CreateRequest{OperationID: "shared-key", Image: "debian:test", TTL: 2 * time.Minute}
		eastReq := workspace.CreateRequest{OperationID: westReq.OperationID, Image: "ubuntu:test", TTL: 3 * time.Minute}
		westSpace, err := service.Create(ctx, owner, westReq)
		requireError(t, err, nil)
		eastSpace, err := service.Create(ctx, east, eastReq)
		requireError(t, err, nil)
		if westSpace.ID == eastSpace.ID || westSpace.Image != westReq.Image || eastSpace.Image != eastReq.Image {
			t.Fatalf("shared key collapsed independent creates: west=%+v east=%+v", westSpace, eastSpace)
		}

		const attemptID, handle = "attempt", "command-handle"
		workspaceIDs := [...]string{westSpace.ID, eastSpace.ID}
		for _, id := range workspaceIDs {
			won, err := store.ReserveCommand(ctx, id, attemptID)
			if err != nil || !won {
				t.Fatalf("reserve command in %s: won=%v err=%v", id, won, err)
			}
		}
		closeWorkspace(t, store)
		store, service = db.service(t, provider)

		before := calls.Load()
		_, err = service.Create(ctx, owner, eastReq)
		requireError(t, err, workspace.ErrCreateConflict)
		for _, denied := range []struct {
			caller identity.Actor
			id     string
		}{{east, westSpace.ID}, {owner, eastSpace.ID}} {
			_, err := service.Get(ctx, denied.caller, denied.id)
			requireError(t, err, workspace.ErrNotFound)
			_, err = service.Run(ctx, denied.caller, denied.id, workspace.Command{Argv: []string{"cmd"}, AttemptID: attemptID})
			requireError(t, err, workspace.ErrNotFound)
			_, err = service.StopAttempt(ctx, denied.caller, denied.id, attemptID)
			requireError(t, err, workspace.ErrNotFound)
			requireError(t, service.Delete(ctx, denied.caller, denied.id), workspace.ErrNotFound)
		}
		if calls.Load() != before {
			t.Fatal("foreign workspace ID or conflicting create reached the provider")
		}
		// Handle binding is one-shot and reports whether a stop was recorded
		// while the launch was waiting for its provider handle.
		for _, id := range workspaceIDs {
			stopping, err := store.BindCommand(ctx, id, attemptID, handle)
			if err != nil || stopping {
				t.Fatalf("foreign stop changed the owner's command in %s: stopping=%v err=%v", id, stopping, err)
			}
		}

		westReplay, err := service.Create(ctx, owner, westReq)
		requireError(t, err, nil)
		eastReplay, err := service.Create(ctx, east, eastReq)
		requireError(t, err, nil)
		if westReplay != westSpace || eastReplay != eastSpace || creates.Load() != 2 {
			t.Fatalf("same-scope replay after reopen changed provisioned workspaces: west=%+v east=%+v creates=%d", westReplay, eastReplay, creates.Load())
		}
	})
}

func TestDeletePersistsAuthoritativeOutcomeAfterCancellation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		status     int
		retryCalls int32
	}{
		{"deleted", http.StatusNoContent, 0},
		{"already-absent", http.StatusNotFound, 0},
		{"provider-failure", http.StatusServiceUnavailable, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, _ *http.Request) {
				writeSandbox(t, w, http.StatusCreated, "Running", time.Now().Add(2*time.Minute))
			})
			mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					w.WriteHeader(tc.status)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			})
			provider := newProvider(t, mux)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dbPath := filepath.Join(t.TempDir(), "delete.db")
			store, service := openWorkspace(t, dbPath, deleteHookProvider{
				Provider: provider,
				afterDelete: func(providerCtx context.Context) {
					cancel()
					if !errors.Is(providerCtx.Err(), context.Canceled) {
						t.Errorf("provider context error = %v, want caller cancellation", providerCtx.Err())
					}
				},
			})
			created, err := service.Create(t.Context(), owner, workspace.CreateRequest{OperationID: "delete-target"})
			requireError(t, err, nil)
			firstErr := service.Delete(ctx, owner, created.ID)
			before := calls.Load()
			if before != 1 {
				t.Fatalf("first deletion made %d provider calls, want 1 (error %v)", before, firstErr)
			}

			closeWorkspace(t, store)
			_, service = openWorkspace(t, dbPath, provider)
			requireError(t, service.Delete(t.Context(), owner, created.ID), nil)
			if retryCalls := calls.Load() - before; retryCalls != tc.retryCalls {
				t.Fatalf("deletion retry after reopening made %d provider calls, want %d (first error %v)", retryCalls, tc.retryCalls, firstErr)
			}
			if tc.retryCalls == 0 {
				requireError(t, firstErr, nil)
			} else if firstErr == nil {
				t.Fatal("non-authoritative provider failure was not returned")
			}
		})
	}
}

type deleteHookProvider struct {
	workspace.Provider
	afterDelete func(context.Context)
}

func (p deleteHookProvider) Delete(ctx context.Context, id string) error {
	err := p.Provider.Delete(ctx, id)
	p.afterDelete(ctx)
	return err
}

func TestExpiredWorkspaceCannotGetOrRun(t *testing.T) {
	ctx := t.Context()
	provider := newProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("expired record reached provider: %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}))
	path := filepath.Join(t.TempDir(), "expired-workspaces.db")
	store, _ := openWorkspace(t, path, provider)
	record := workspace.Record{ID: "expired", Owner: owner, Request: workspace.CreateRequest{OperationID: "create-expired"}, Image: policy.DefaultImage}
	if reserved, err := store.Reserve(ctx, record); err != nil || !reserved {
		t.Fatalf("reserve fixture: %v, %v", reserved, err)
	}
	if _, err := store.Bind(ctx, record.ID, workspace.Runtime{ID: providerID, ExpiresAt: time.Unix(1_700_000_000, 0)}); err != nil {
		t.Fatalf("bind fixture: %v", err)
	}
	closeWorkspace(t, store)
	_, service := openWorkspace(t, path, provider)
	_, err := service.Get(ctx, owner, record.ID)
	requireError(t, err, workspace.ErrNotFound)
	_, err = service.Run(ctx, owner, record.ID, workspace.Command{Argv: []string{"command"}})
	requireError(t, err, workspace.ErrNotFound)
}

func TestRunDistinguishesProgramExitFromProviderFailures(t *testing.T) {
	for _, trial := range []struct {
		name  string
		event string
		fail  bool
		exit  int
	}{
		{"completed", `{"type":"execution_complete","exit_code":0}`, false, 0},
		{"nonzero exit", `{"type":"execution_complete","exit_code":17}`, false, 17},
		{"error exit", `{"type":"error","error":{"ename":"CommandExecError","exit_code":19}}`, false, 19},
		{"flat error exit", `{"type":"error","ename":"CommandExecError","exit_code":17}`, false, 17},
		{"missing exit code", `{"type":"execution_complete"}`, true, 0},
		{"malformed terminal then success", "{\"type\":\"execution_complete\",\"exit_code\":\"0\"}\n{\"type\":\"execution_complete\",\"exit_code\":0}", true, 0},
		{"missing exit then success", "{\"type\":\"execution_complete\"}\n{\"type\":\"execution_complete\",\"exit_code\":0}", true, 0},
		{"duplicate exit", "{\"type\":\"execution_complete\",\"exit_code\":0}\n{\"type\":\"execution_complete\",\"exit_code\":0}", true, 0},
		{"missing terminal event", `{"type":"stdout","text":"incomplete output"}`, true, 0},
		{"failed to start", `{"type":"error","error":{"ename":"CommandStartError","evalue":"17"}}`, true, 0},
	} {
		t.Run(trial.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
				writeJSON(t, w, http.StatusOK, map[string]string{"endpoint": "http://" + r.Host + "/execd"})
			})
			mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, trial.event+"\n")
			})
			provider := fixtureProvider(t, mux, opensandbox.Config{ApprovedCommandOutputCompleteOnExit: true})
			result, err := provider.Run(testContext(t), providerID, workspace.Command{Argv: []string{"app"}})
			if (err != nil) != trial.fail || result.ExitCode != trial.exit {
				t.Fatalf("run = %+v, %v; want exit %d, provider error: %v", result, err, trial.exit, trial.fail)
			}
		})
	}
}

func newProvider(t *testing.T, handler http.Handler) *opensandbox.Provider {
	t.Helper()
	return fixtureProvider(t, handler, opensandbox.Config{})
}

func fixtureProvider(t *testing.T, handler http.Handler, cfg opensandbox.Config) *opensandbox.Provider {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	cfg.URL, cfg.APIKey, cfg.AllowLoopbackHTTP = server.URL, providerKey, true
	provider, err := opensandbox.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return provider
}

func openWorkspace(t *testing.T, path string, provider workspace.Provider) (durableStore, *workspace.Service) {
	t.Helper()
	return (storeFixture{"sqlite", path}).service(t, provider)
}

func closeWorkspace(t *testing.T, store io.Closer) {
	t.Helper()
	if err := store.Close(); err != nil {
		t.Error(err)
	}
}

func checkControl(t *testing.T, r *http.Request) {
	t.Helper()
	if r.Header.Get("OPEN-SANDBOX-API-KEY") != providerKey {
		t.Error("SDK request did not authenticate to the OpenSandbox control plane")
	}
}

func readCreate(t *testing.T, r *http.Request, image string, ttl int) string {
	t.Helper()
	checkControl(t, r)
	var body struct {
		Image        struct{ URI string }
		Timeout      int
		SecureAccess bool
		Metadata     map[string]string
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Errorf("decode create request: %v", err)
	}
	if body.Image.URI != image || body.Timeout != ttl || !body.SecureAccess || body.Metadata[metadataKey] == "" {
		t.Errorf("create request: got %+v, want image %s, TTL %d, secured access and reconciliation metadata", body, image, ttl)
	}
	return body.Metadata[metadataKey]
}

func writeSandbox(t *testing.T, w http.ResponseWriter, code int, state string, expiry time.Time) {
	t.Helper()
	writeJSON(t, w, code, map[string]any{"id": providerID, "status": map[string]string{"state": state}, "expiresAt": expiry})
}

func writeJSON(t *testing.T, w http.ResponseWriter, code int, body any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		t.Error(err)
	}
}

func writeEvent(t *testing.T, w http.ResponseWriter, event string) {
	t.Helper()
	w.Header().Set("Content-Type", "text/event-stream")
	if _, err := io.WriteString(w, fmt.Sprintf("data: %s\n\n", event)); err != nil {
		t.Error(err)
	}
}

func requireError(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}
