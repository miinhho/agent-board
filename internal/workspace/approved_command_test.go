package workspace_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
)

var approvedDefinition = workspace.ApprovedCommandDefinition{
	Image:          "registry.test/acme/fixture@sha256:" + strings.Repeat("9", 64),
	Argv:           []string{"/usr/bin/fixture", "--request-json"},
	MaxInputBytes:  128,
	MaxOutputBytes: 128,
	Timeout:        3 * time.Second,
}

const approvedInput = `{"body":"; $(touch marker) ' \"","enabled":true}`

func TestApprovedCommandExactResultAndPrivateFreshSandbox(t *testing.T) {
	mux := http.NewServeMux()
	var creates, runs, deletes atomic.Int32
	references := make(chan string, 2)
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		creates.Add(1)
		ref := readCreate(t, r, approvedDefinition.Image, 60)
		select {
		case references <- ref:
		default:
			t.Error("more than one sandbox created per invocation")
		}
		writeSandbox(t, w, http.StatusCreated, "Pending", time.Now().Add(time.Minute))
	})
	approvedExecdFixture(t, mux, func(w http.ResponseWriter, r *http.Request) {
		runs.Add(1)
		var wire struct {
			Shell      string            `json:"command"`
			Argv       []string          `json:"argv"`
			Env        map[string]string `json:"envs"`
			Background bool              `json:"background"`
			Timeout    int64             `json:"timeout"`
		}
		if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
			t.Errorf("decode command request: %v", err)
		}
		if wire.Shell != "" || wire.Background || len(wire.Env) != 0 || wire.Timeout < 1 || wire.Timeout > approvedDefinition.Timeout.Milliseconds() ||
			!reflect.DeepEqual(wire.Argv, []string{"/usr/bin/fixture", "--request-json", approvedInput}) {
			t.Errorf("expected one bounded foreground command with literal argv, got %+v", wire)
		}
		writeEvent(t, w, `{"type":"init","text":"execution"}`)
		if _, err := fmt.Fprint(w, `{"type":"stdout","text":"{"}`, "\r\n", `{"type":"stderr","text":"not a result"}`, "\r\n"); err != nil {
			t.Error(err)
		}
		writeEvent(t, w, `{"type":"stdout","text":"  \"fixture\": [2, true]"}`)
		writeEvent(t, w, `{"type":"stdout","text":"}"}`)
		writeEvent(t, w, `{"type":"execution_complete","exit_code":0}`)
	})
	mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
		checkControl(t, r)
		deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})

	_, service := openWorkspace(t, filepath.Join(t.TempDir(), "workspaces.db"), newProvider(t, mux))
	ctx := testContext(t)
	for _, caller := range []identity.Principal{owner, {Kind: identity.User, TenantID: "other-tenant", SubjectID: owner.SubjectID}} {
		got, err := service.RunApprovedCommand(ctx, caller, approvedDefinition, json.RawMessage(approvedInput))
		if err != nil || string(got) != "{\n  \"fixture\": [2, true]\n}" {
			t.Fatalf("result = %q, %v", got, err)
		}
		_, err = service.Run(ctx, caller, providerID, workspace.Command{Argv: []string{"anything"}})
		requireError(t, err, workspace.ErrNotFound)
	}
	if creates.Load() != 2 || runs.Load() != 2 || deletes.Load() != 2 {
		t.Fatalf("expected fresh, deleted sandbox per invocation: creates=%d runs=%d deletes=%d", creates.Load(), runs.Load(), deletes.Load())
	}
	if a, b := <-references, <-references; a == "" || b == "" || a == b {
		t.Fatalf("expected distinct sandbox references per invocation: %q, %q", a, b)
	}
}

func TestApprovedCommandRejectsInvalidInputBeforeOpenSandbox(t *testing.T) {
	var requests atomic.Int32
	provider := newProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	_, service := openWorkspace(t, filepath.Join(t.TempDir(), "workspaces.db"), provider)
	ctx := testContext(t)
	for _, invalid := range []string{"", `null`, `[]`, `{} {}`, `{"broken":}`, `{"nested":{"flag":false,"f\u006cag":true}}`, `{"value":"` + strings.Repeat("a", 128) + `"}`} {
		got, err := service.RunApprovedCommand(ctx, owner, approvedDefinition, json.RawMessage(invalid))
		requireError(t, err, workspace.ErrInvalidCommandInput)
		if got != nil {
			t.Fatalf("invalid input returned %q", got)
		}
	}
	unpinned := approvedDefinition
	unpinned.Image = "registry.test/acme/fixture:latest"
	_, err := service.RunApprovedCommand(ctx, owner, unpinned, json.RawMessage(approvedInput))
	requireError(t, err, workspace.ErrInvalidArgument)
	_, err = service.RunApprovedCommand(ctx, identity.Principal{Kind: identity.Workload, TenantID: owner.TenantID, SubjectID: owner.SubjectID}, approvedDefinition, json.RawMessage(approvedInput))
	requireError(t, err, workspace.ErrUnauthorized)
	if requests.Load() != 0 {
		t.Fatal("invalid input, unpinned image, or unauthorized caller reached OpenSandbox")
	}
}

func TestApprovedCommandReturnsNoPartialResultAndDeletesSandbox(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(*testing.T, http.ResponseWriter)
		want  error
	}{
		{"nonzero", approvedEvents(`{"type":"error","error":{"ename":"CommandExecError","exit_code":19}}`), workspace.ErrCommandNonzeroExit},
		{"provider deadline", approvedEvents(`{"type":"error","error":{"ename":"CommandTimeout","exit_code":-1}}`), workspace.ErrCommandDeadline},
		{"invalid stdout", approvedEvents(`{"type":"stdout","text":"not JSON"}`, `{"type":"execution_complete","exit_code":0}`), workspace.ErrInvalidCommandOutput},
		{"not stdout", approvedEvents(`{"type":"result","text":"{}"}`, `{"type":"execution_complete","exit_code":0}`), workspace.ErrInvalidCommandOutput},
		{"missing terminal event", approvedEvents(), workspace.ErrInvalidCommandOutput},
		{"unproven exit", approvedEvents(`{"type":"execution_complete"}`), workspace.ErrInvalidCommandOutput},
		{"decoded output limit", approvedEvents(fmt.Sprintf(`{"type":"stderr","text":%q}`, strings.Repeat("x", 128)), `{"type":"execution_complete","exit_code":0}`), workspace.ErrCommandOutputOverflow},
		{"single wire frame limit", func(t *testing.T, w http.ResponseWriter) {
			approvedEvents()(t, w)
			// The bounded reader may close the stream while the fixture is writing.
			_, _ = fmt.Fprint(w, ":", strings.Repeat("x", 8192), "\n\n")
			writeEvent(t, w, `{"type":"execution_complete","exit_code":0}`)
		}, workspace.ErrCommandOutputOverflow},
		{"multiline wire frame limit", func(t *testing.T, w http.ResponseWriter) {
			approvedEvents()(t, w)
			_, _ = fmt.Fprint(w, strings.Repeat(":"+strings.Repeat("x", 127)+"\r\n", 64), "\r\n")
			writeEvent(t, w, `{"type":"execution_complete","exit_code":0}`)
		}, workspace.ErrCommandOutputOverflow},
		{"global wire limit after exit", func(t *testing.T, w http.ResponseWriter) {
			approvedEvents(`{"type":"execution_complete","exit_code":0}`)(t, w)
			_, _ = fmt.Fprint(w, strings.Repeat(":"+strings.Repeat("x", 1023)+"\n\n", 96))
		}, workspace.ErrCommandOutputOverflow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
				readCreate(t, r, approvedDefinition.Image, 60)
				writeSandbox(t, w, http.StatusCreated, "Pending", time.Now().Add(time.Minute))
			})
			approvedExecdFixture(t, mux, func(w http.ResponseWriter, _ *http.Request) { tc.write(t, w) })
			var deletes atomic.Int32
			mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
				checkControl(t, r)
				deletes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			})
			service, err := workspace.NewService(nil, newProvider(t, mux), policy)
			if err != nil {
				t.Fatal(err)
			}
			got, err := service.RunApprovedCommand(testContext(t), owner, approvedDefinition, json.RawMessage(approvedInput))
			requireError(t, err, tc.want)
			if tc.want == workspace.ErrCommandDeadline {
				requireError(t, err, context.DeadlineExceeded)
			}
			if got != nil || deletes.Load() != 1 {
				t.Fatalf("failed command returned %q, deleted %d sandboxes", got, deletes.Load())
			}
		})
	}
}

func TestApprovedCommandCancellationDeletesSandbox(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		readCreate(t, r, approvedDefinition.Image, 60)
		writeSandbox(t, w, http.StatusCreated, "Pending", time.Now().Add(time.Minute))
	})
	approvedExecdFixture(t, mux, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		writeEvent(t, w, `{"type":"stdout","text":"{}"}`)
		w.(http.Flusher).Flush()
		cancel()
		<-r.Context().Done()
	})
	var deletes atomic.Int32
	mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
		checkControl(t, r)
		deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	service, err := workspace.NewService(nil, newProvider(t, mux), policy)
	if err != nil {
		t.Fatal(err)
	}
	got, err := service.RunApprovedCommand(ctx, owner, approvedDefinition, json.RawMessage(approvedInput))
	requireError(t, err, context.Canceled)
	if got != nil || deletes.Load() != 1 {
		t.Fatalf("canceled command returned %q, deleted %d sandboxes", got, deletes.Load())
	}
}

func TestApprovedCommandReconcilesAmbiguousCreateForCleanup(t *testing.T) {
	for _, visible := range []bool{true, false} {
		t.Run(fmt.Sprintf("visible=%t", visible), func(t *testing.T) {
			mux := http.NewServeMux()
			var creates, finds, deletes atomic.Int32
			var reference atomic.Pointer[string]
			mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
				creates.Add(1)
				ref := readCreate(t, r, approvedDefinition.Image, 60)
				reference.Store(&ref)
				http.Error(w, "gateway lost provider reply", http.StatusBadGateway)
			})
			mux.HandleFunc("GET "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
				finds.Add(1)
				checkControl(t, r)
				filter, err := url.ParseQuery(r.URL.Query().Get("metadata"))
				ref := reference.Load()
				if err != nil || ref == nil || filter.Get(metadataKey) != *ref {
					t.Errorf("wrong reconciliation reference: %q", r.URL.RawQuery)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				items := []map[string]any{}
				if visible {
					items = append(items, map[string]any{
						"id": providerID, "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Minute),
						"metadata": map[string]string{metadataKey: *ref},
					})
				}
				writeJSON(t, w, http.StatusOK, map[string]any{"items": items})
			})
			mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
				checkControl(t, r)
				deletes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			})
			service, err := workspace.NewService(nil, newProvider(t, mux), policy)
			if err != nil {
				t.Fatal(err)
			}
			got, err := service.RunApprovedCommand(testContext(t), owner, approvedDefinition, json.RawMessage(approvedInput))
			requireError(t, err, workspace.ErrCommandUnavailable)
			if !visible {
				requireError(t, err, workspace.ErrCommandCleanup)
			}
			if got != nil || creates.Load() != 1 || finds.Load() != 1 || (deletes.Load() == 1) != visible {
				t.Fatalf("ambiguous create returned %q: creates=%d finds=%d deletes=%d", got, creates.Load(), finds.Load(), deletes.Load())
			}
		})
	}
}

func approvedExecdFixture(t *testing.T, mux *http.ServeMux, run http.HandlerFunc) {
	t.Helper()
	mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
		checkControl(t, r)
		if r.URL.Query().Get("use_server_proxy") != "false" {
			t.Error("expected direct sandbox endpoint")
		}
		writeJSON(t, w, http.StatusOK, map[string]any{
			"endpoint": "http://" + r.Host + "/execd",
			"headers":  map[string]string{"X-Sandbox-Access": "test-sandbox-token", "open-sandbox-api-key": providerKey},
		})
	})
	checkSandboxHeader := func(r *http.Request) {
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "" || r.Header.Get("X-Sandbox-Access") != "test-sandbox-token" {
			t.Error("execd did not receive only sandbox-scoped credentials")
		}
	}
	mux.HandleFunc("GET /execd/ping", func(w http.ResponseWriter, r *http.Request) {
		checkSandboxHeader(r)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		checkSandboxHeader(r)
		run(w, r)
	})
}

func approvedEvents(events ...string) func(*testing.T, http.ResponseWriter) {
	return func(t *testing.T, w http.ResponseWriter) {
		writeEvent(t, w, `{"type":"stdout","text":"{}"}`)
		for _, event := range events {
			writeEvent(t, w, event)
		}
	}
}
