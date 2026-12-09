package workspace_test

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/workspace"
)

func TestStopAttemptDuringEndpointResolutionPreventsSubmission(t *testing.T) {
	runWorkspaceStores(t, func(t *testing.T, db storeFixture) {
		ctx := testContext(t)
		resolving := make(chan struct{}, 1)
		release := make(chan struct{})
		var launches atomic.Int32
		mux := http.NewServeMux()
		mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, _ *http.Request) {
			writeSandbox(t, w, http.StatusCreated, "Running", time.Now().Add(time.Minute))
		})
		mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
			select {
			case resolving <- struct{}{}:
			default:
			}
			select {
			case <-release:
				writeJSON(t, w, http.StatusOK, map[string]string{"endpoint": "http://" + r.Host + "/execd"})
			case <-r.Context().Done():
			}
		})
		mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, _ *http.Request) {
			launches.Add(1)
			writeEvent(t, w, `{"type":"execution_complete","exit_code":0}`)
		})
		provider := newProvider(t, mux)
		_, runner := db.service(t, provider)
		_, stopper := db.service(t, provider)
		space, err := runner.Create(ctx, owner, workspace.CreateRequest{OperationID: "shared"})
		requireError(t, err, nil)
		command := workspace.Command{Argv: []string{"app"}, AttemptID: "resolving"}
		done := make(chan error, 1)
		go func() {
			_, err := runner.Run(ctx, owner, space.ID, command)
			done <- err
		}()
		select {
		case <-resolving:
		case <-ctx.Done():
			t.Fatal("command did not reach endpoint resolution")
		}
		confirmed, err := stopper.StopAttempt(ctx, owner, space.ID, command.AttemptID)
		close(release)
		if err != nil || !confirmed {
			t.Errorf("stop during endpoint resolution = %t, %v; want confirmed no-start", confirmed, err)
		}
		if err := <-done; err == nil || ctx.Err() != nil {
			t.Errorf("stopped attempt returned %v (context: %v); want launch rejection", err, ctx.Err())
		}
		if got := launches.Load(); got != 0 {
			t.Errorf("execd received %d command submissions after pre-submit stop", got)
		}
	})
}

func TestAttemptCommandFenceAndHandleSurviveRestart(t *testing.T) {
	runWorkspaceStores(t, testAttemptCommandFenceAndHandleSurviveRestart)
}

func testAttemptCommandFenceAndHandleSurviveRestart(t *testing.T, db storeFixture) {
	ctx := testContext(t)
	var launches, stops atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, _ *http.Request) {
		writeSandbox(t, w, http.StatusCreated, "Running", time.Now().Add(time.Minute))
	})
	mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, map[string]string{"endpoint": "http://" + r.Host + "/execd"})
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, _ *http.Request) {
		launches.Add(1)
		// Disconnect after init, without reporting process exit.
		writeEvent(t, w, `{"type":"init","text":"provider-handle"}`)
	})
	mux.HandleFunc("DELETE /execd/command", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("id") != "provider-handle" {
			t.Error("interrupt did not use the original provider handle")
		}
		stops.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /execd/command/status/provider-handle", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(t, w, http.StatusOK, map[string]any{"id": "provider-handle", "finished_at": time.Now().UTC()})
	})
	provider := newProvider(t, mux)
	store, svc := db.service(t, provider)
	space, err := svc.Create(ctx, owner, workspace.CreateRequest{OperationID: "shared"})
	if err != nil {
		t.Fatal(err)
	}
	command := workspace.Command{Argv: []string{"app"}, AttemptID: "started"}
	if _, err := svc.Run(ctx, owner, space.ID, command); err == nil {
		t.Fatal("stream disconnect was treated as an exit")
	}
	if confirmed, err := svc.StopAttempt(ctx, owner, space.ID, "not-started"); err != nil || !confirmed {
		t.Fatalf("stop before launch = %t, %v", confirmed, err)
	}
	closeWorkspace(t, store)
	_, svc = db.service(t, provider)
	command.AttemptID = "not-started"
	if _, err := svc.Run(ctx, owner, space.ID, command); err == nil || launches.Load() != 1 {
		t.Fatalf("late launch crossed the fence: err=%v provider launches=%d", err, launches.Load())
	}
	for range 2 {
		if confirmed, err := svc.StopAttempt(ctx, owner, space.ID, "started"); err != nil || !confirmed || stops.Load() != 1 {
			t.Fatalf("stop after restart = %t, %v; interrupts=%d", confirmed, err, stops.Load())
		}
	}
}
