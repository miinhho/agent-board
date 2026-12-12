package workspace_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

var approvedDefinition = workspace.ApprovedCommandDefinition{
	Image:          "registry.test/acme/fixture@sha256:" + strings.Repeat("9", 64),
	Argv:           []string{"/usr/bin/fixture", "--request-json"},
	MaxInputBytes:  128,
	MaxOutputBytes: 128,
	Timeout:        3 * time.Second,
}

const approvedInput = `{"body":"; $(touch marker) ' \"","enabled":true}`

type reservationObserver struct {
	workspace.Store
	reserved atomic.Bool
}

func (s *reservationObserver) Reserve(ctx context.Context, record workspace.Record) (bool, error) {
	reserved, err := s.Store.Reserve(ctx, record)
	if reserved {
		s.reserved.Store(true)
	}
	return reserved, err
}

func TestApprovedCommandExactResultAndPrivateFreshSandbox(t *testing.T) {
	runWorkspaceStores(t, testApprovedCommandExactResultAndPrivateFreshSandbox)
}

func testApprovedCommandExactResultAndPrivateFreshSandbox(t *testing.T, db storeFixture) {
	mux := http.NewServeMux()
	ids := [...]string{"private-first", "private-second"}
	var creates atomic.Int32
	var runs, deletes [len(ids)]atomic.Int32
	references := make(chan string, 2)
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		index := int(creates.Add(1)) - 1
		if index >= len(ids) {
			t.Error("unexpected extra create")
			w.WriteHeader(http.StatusConflict)
			return
		}
		ref := readCreate(t, r, approvedDefinition.Image, 60)
		references <- ref
		writeJSON(t, w, http.StatusCreated, map[string]any{
			"id": ids[index], "status": map[string]string{"state": "Pending"}, "expiresAt": time.Now().Add(time.Minute),
		})
	})
	run := func(w http.ResponseWriter, r *http.Request) {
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
	}
	for i, id := range ids {
		approvedExecdFixture(t, mux, id, func(w http.ResponseWriter, r *http.Request) {
			runs[i].Add(1)
			run(w, r)
		})
		mux.HandleFunc("DELETE "+lifecycleURL+"/"+id, func(w http.ResponseWriter, r *http.Request) {
			checkControl(t, r)
			deletes[i].Add(1)
			w.WriteHeader(http.StatusNoContent)
		})
	}

	provider := newProvider(t, mux)
	store := &reservationObserver{Store: db.open(t)}
	service, err := workspace.NewService(store, provider, policy)
	requireError(t, err, nil)
	ctx := testContext(t)
	for i, caller := range []identity.Actor{owner, {Namespace: "other-namespace", Principal: owner.Principal}} {
		got, err := service.RunApprovedCommand(ctx, caller, approvedDefinition, json.RawMessage(approvedInput))
		if err != nil || string(got) != "{\n  \"fixture\": [2, true]\n}" {
			t.Fatalf("result = %q, %v", got, err)
		}
		if creates.Load() != int32(i+1) {
			t.Fatalf("after invocation %d: %d creates", i, creates.Load())
		}
		for j, id := range ids {
			var want int32
			if j <= i {
				want = 1
			}
			if runs[j].Load() != want || deletes[j].Load() != want {
				t.Fatalf("after invocation %d, sandbox %s: commands=%d deletion requests=%d, want %d each", i, id, runs[j].Load(), deletes[j].Load(), want)
			}
		}
		_, err = service.Run(ctx, caller, ids[i], workspace.Command{Argv: []string{"anything"}})
		requireError(t, err, workspace.ErrNotFound)
	}
	if store.reserved.Load() {
		t.Fatal("private command reserved a public Workspace")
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
		requireError(t, err, command.ErrInvalidCommandInput)
		if got != nil {
			t.Fatalf("invalid input returned %q", got)
		}
	}
	unpinned := approvedDefinition
	unpinned.Image = "registry.test/acme/fixture:latest"
	_, err := service.RunApprovedCommand(ctx, owner, unpinned, json.RawMessage(approvedInput))
	requireError(t, err, workspace.ErrInvalidArgument)
	_, err = service.RunApprovedCommand(ctx, identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: owner.SubjectID}}, approvedDefinition, json.RawMessage(approvedInput))
	requireError(t, err, workspace.ErrUnauthorized)
	if requests.Load() != 0 {
		t.Fatal("invalid input, unpinned image, or unauthorized caller reached OpenSandbox")
	}
}

func TestApprovedCommandReturnsNoPartialResultAndRequestsDeletion(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(*testing.T, http.ResponseWriter)
		want  error
	}{
		{"nonzero", approvedEvents(`{"type":"error","error":{"ename":"CommandExecError","exit_code":19}}`), workspace.ErrCommandNonzeroExit},
		{"provider deadline", approvedEvents(`{"type":"error","error":{"ename":"CommandTimeout","exit_code":-1}}`), workspace.ErrCommandDeadline},
		{"invalid stdout", approvedEvents(`{"type":"stdout","text":"not JSON"}`, `{"type":"execution_complete","exit_code":0}`), workspace.ErrInvalidCommandOutput},
		{"not stdout", approvedEvents(`{"type":"result","text":"{}"}`, `{"type":"execution_complete","exit_code":0}`), workspace.ErrInvalidCommandOutput},
		{"late native output without opt-in", func(t *testing.T, w http.ResponseWriter) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "{\"type\":\"stdout\",\"text\":\"{}\"}\n\n{\"type\":\"execution_complete\",\"exit_code\":0}\n\n")
			w.(http.Flusher).Flush()
			_, _ = io.WriteString(w, "{\"type\":\"stdout\",\"text\":\"late\"}\n\n")
		}, workspace.ErrInvalidCommandOutput},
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
			approvedExecdFixture(t, mux, providerID, func(w http.ResponseWriter, _ *http.Request) { tc.write(t, w) })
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
				t.Fatalf("failed command returned %q, sent %d deletion requests", got, deletes.Load())
			}
		})
	}
}

func TestApprovedCommandNativeCompletionRejectsInvalidOutput(t *testing.T) {
	const complete = `{"type":"execution_complete","exit_code":0}`
	const stdout = `{"type":"stdout","text":"{}"}`
	for _, tc := range []struct {
		name, body, framing string
		want                error
	}{
		{"missing exit code", stdout + "\n" + `{"type":"execution_complete"}` + "\n", "", workspace.ErrInvalidCommandOutput},
		{"nonzero exit", stdout + "\n" + `{"type":"execution_complete","exit_code":7}` + "\n", "", workspace.ErrCommandNonzeroExit},
		{"incomplete JSON", `{"type":"stdout","text":"{"}` + "\n" + complete + "\n", "", workspace.ErrInvalidCommandOutput},
		{"mixed framing", stdout + "\n\ndata: not-json\n" + complete + "\n\n", "", workspace.ErrInvalidCommandOutput},
		{"aborted chunked response with buffered terminal", stdout + "\n\n" + complete, "aborted-chunk", workspace.ErrCommandUnavailable},
		{"truncated fixed-length response after terminal", stdout + "\n\n" + complete + "\n\n", "truncated-length", workspace.ErrCommandUnavailable},
		{"truncated compressed stream after terminal", stdout + "\n\n" + complete + "\n\n", "truncated-gzip", workspace.ErrCommandUnavailable},
		{"compressed stream with late output", stdout + "\n\n" + complete + "\n\n" + stdout + "\n\n", "gzip", workspace.ErrInvalidCommandOutput},
		{"decoded output overflow", fmt.Sprintf(`{"type":"stderr","text":%q}`, strings.Repeat("x", 129)) + "\n" + complete + "\n", "", workspace.ErrCommandOutputOverflow},
		{"native frame overflow", fmt.Sprintf(`{"type":"ping","text":%q}`, strings.Repeat("x", 8192)) + "\n" + stdout + "\n" + complete + "\n", "", workspace.ErrCommandOutputOverflow},
		{"native stream overflow", strings.Repeat(fmt.Sprintf(`{"type":"ping","text":%q}`, strings.Repeat("x", 1024))+"\n", 96) + stdout + "\n" + complete + "\n", "", workspace.ErrCommandOutputOverflow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
				readCreate(t, r, approvedDefinition.Image, 60)
				writeSandbox(t, w, http.StatusCreated, "Running", time.Now().Add(time.Minute))
			})
			approvedExecdFixture(t, mux, providerID, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				switch tc.framing {
				case "truncated-length":
					w.Header().Set("Content-Length", "1000")
				case "gzip", "truncated-gzip":
					w.Header().Set("Content-Encoding", "gzip")
					compressed := gzip.NewWriter(w)
					if _, err := io.WriteString(compressed, tc.body); err != nil {
						t.Errorf("write compressed events: %v", err)
					}
					if tc.framing == "truncated-gzip" {
						if err := compressed.Flush(); err != nil {
							t.Errorf("flush compressed events: %v", err)
						}
					} else if err := compressed.Close(); err != nil {
						t.Errorf("close compressed events: %v", err)
					}
					w.(http.Flusher).Flush()
					return
				}
				_, _ = io.WriteString(w, tc.body)
				w.(http.Flusher).Flush()
				if tc.framing == "aborted-chunk" {
					panic(http.ErrAbortHandler)
				}
			})
			var deletes atomic.Int32
			mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
				checkControl(t, r)
				deletes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			})
			provider := fixtureProvider(t, mux, opensandbox.Config{ApprovedCommandOutputCompleteOnExit: true})
			service, err := workspace.NewService(nil, provider, policy)
			requireError(t, err, nil)
			got, err := service.RunApprovedCommand(testContext(t), owner, approvedDefinition, json.RawMessage(approvedInput))
			requireError(t, err, tc.want)
			if got != nil || deletes.Load() != 1 {
				t.Fatalf("failed command returned %q, sent %d deletion requests", got, deletes.Load())
			}
		})
	}
}

func TestApprovedCommandCancellationRequestsDeletion(t *testing.T) {
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		readCreate(t, r, approvedDefinition.Image, 60)
		writeSandbox(t, w, http.StatusCreated, "Pending", time.Now().Add(time.Minute))
	})
	approvedExecdFixture(t, mux, providerID, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "{\"type\":\"stdout\",\"text\":\"{}\"}\n\n")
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
	provider := fixtureProvider(t, mux, opensandbox.Config{ApprovedCommandOutputCompleteOnExit: true})
	service, err := workspace.NewService(nil, provider, policy)
	if err != nil {
		t.Fatal(err)
	}
	got, err := service.RunApprovedCommand(ctx, owner, approvedDefinition, json.RawMessage(approvedInput))
	requireError(t, err, context.Canceled)
	if got != nil || deletes.Load() != 1 {
		t.Fatalf("canceled command returned %q, sent %d deletion requests", got, deletes.Load())
	}
}

func TestApprovedCommandReportsLifecycleOutcomeWithoutConfirmingRuntimeExit(t *testing.T) {
	for _, tc := range []struct {
		status  int
		outcome string
		wantErr error
	}{
		{http.StatusNoContent, "accepted", nil},
		{http.StatusNotFound, "not_found", nil},
		{http.StatusServiceUnavailable, "unconfirmed", workspace.ErrCommandCleanup},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			var logs bytes.Buffer
			prev := slog.Default()
			writer, flags := log.Writer(), log.Flags()
			slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
			t.Cleanup(func() {
				slog.SetDefault(prev)
				log.SetOutput(writer)
				log.SetFlags(flags)
			})
			mux := http.NewServeMux()
			var ref atomic.Pointer[string]
			mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
				reference := readCreate(t, r, approvedDefinition.Image, 60)
				ref.Store(&reference)
				writeSandbox(t, w, http.StatusCreated, "Running", time.Now().Add(time.Minute))
			})
			approvedExecdFixture(t, mux, providerID, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "{\"type\":\"stdout\",\"text\":\"{}\"}\n\n{\"type\":\"execution_complete\",\"exit_code\":0}\n\n")
			})
			mux.HandleFunc("DELETE "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
			})
			provider := fixtureProvider(t, mux, opensandbox.Config{ApprovedCommandOutputCompleteOnExit: true})
			service, err := workspace.NewService(nil, provider, policy)
			requireError(t, err, nil)
			result, err := service.RunApprovedCommand(testContext(t), owner, approvedDefinition, json.RawMessage(approvedInput))
			requireError(t, err, tc.wantErr)
			if (tc.wantErr == nil && string(result) != "{}") || (tc.wantErr != nil && result != nil) {
				t.Fatalf("unexpected command result %q", result)
			}
			var record struct {
				Reference       string
				DeletionRequest string `json:"deletion_request"`
				RuntimeExit     string `json:"runtime_exit"`
			}
			if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
				t.Fatalf("invalid cleanup diagnostic: %q: %v", logs.String(), err)
			}
			if want := ref.Load(); want == nil || record.Reference != *want || record.DeletionRequest != tc.outcome || record.RuntimeExit != "unconfirmed" {
				t.Fatalf("incorrect cleanup diagnostic: %s", logs.String())
			}
		})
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

func approvedExecdFixture(t *testing.T, mux *http.ServeMux, id string, run http.HandlerFunc) {
	t.Helper()
	dataPath := "/execd/" + id
	mux.HandleFunc("GET "+lifecycleURL+"/"+id+"/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		checkControl(t, r)
		if r.URL.Query().Get("use_server_proxy") != "false" {
			t.Error("expected direct sandbox endpoint")
		}
		writeJSON(t, w, http.StatusOK, map[string]any{
			"endpoint": "http://" + r.Host + dataPath,
			"headers":  map[string]string{"X-Sandbox-Access": "token-" + id, "open-sandbox-api-key": providerKey},
		})
	})
	checkSandboxHeader := func(r *http.Request) {
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "" || r.Header.Get("X-Sandbox-Access") != "token-"+id {
			t.Error("execd did not receive only sandbox-scoped credentials")
		}
	}
	mux.HandleFunc("GET "+dataPath+"/ping", func(w http.ResponseWriter, r *http.Request) {
		checkSandboxHeader(r)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("POST "+dataPath+"/command", func(w http.ResponseWriter, r *http.Request) {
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
