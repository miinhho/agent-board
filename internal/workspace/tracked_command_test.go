package workspace_test

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

func trackedCommandServices(t *testing.T, ctx context.Context, mux *http.ServeMux) (*workspace.PolicyService, *workspace.PolicyService, string) {
	t.Helper()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, _ *http.Request) {
		writeSandbox(t, w, http.StatusCreated, "Running", time.Now().Add(time.Minute))
	})
	provider := newProvider(t, mux)
	path := filepath.Join(t.TempDir(), "workspace.sqlite")
	open := func() *workspace.PolicyService {
		store, err := workspacestorage.OpenSQLiteWithCreatePolicy(ctx, path)
		requireError(t, err, nil)
		t.Cleanup(func() { closeWorkspace(t, store) })
		svc, err := workspace.NewPolicyService(store, provider, managedPolicyLimits(), func(context.Context, identity.Actor) (bool, error) { return true, nil })
		requireError(t, err, nil)
		t.Cleanup(svc.StopObservers)
		return svc
	}
	runner := open()
	_, err := runner.SetCreatePolicy(ctx, policyOperator, policyMutation("set", 0, ubuntuPolicy()))
	requireError(t, err, nil)
	space, err := runner.Create(ctx, policyOperator, workspace.CreateRequest{OperationID: "create"})
	requireError(t, err, nil)
	return runner, open(), space.ID
}

func TestTrackedCommandAdmission(t *testing.T) {
	ctx := testContext(t)
	var resolutions, launches atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
		resolutions.Add(1)
		writeJSON(t, w, http.StatusOK, map[string]string{"endpoint": "http://" + r.Host + "/execd"})
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, _ *http.Request) {
		launches.Add(1)
		writeEvent(t, w, `{"type":"init","text":"provider-handle"}`)
		// No exit: an ambiguous result after the POST must not be an admission refusal.
	})
	runner, _, id := trackedCommandServices(t, ctx, mux)
	command := workspace.Command{Argv: []string{"app"}, AttemptID: "admission"}
	denied := errors.New("admission revoked")
	for _, denyAt := range []int32{1, 2} {
		var checks atomic.Int32
		_, err := runner.RunTracked(ctx, policyOperator, id, command, func(context.Context) error {
			if checks.Add(1) == denyAt {
				return denied
			}
			return nil
		})
		var refusal *workspace.TrackedCommandNotSubmitted
		if !errors.As(err, &refusal) || !errors.Is(err, denied) || checks.Load() != denyAt || resolutions.Load() != denyAt-1 || launches.Load() != 0 {
			t.Fatalf("gate %d: error=%v checks=%d resolutions=%d launches=%d", denyAt, err, checks.Load(), resolutions.Load(), launches.Load())
		}
	}
	// The second denial happened before reservation: the same attempt can still submit.
	_, err := runner.RunTracked(ctx, policyOperator, id, command, allowTrackedCommand)
	var refusal *workspace.TrackedCommandNotSubmitted
	if err == nil || errors.As(err, &refusal) || launches.Load() != 1 {
		t.Fatalf("post-submit disconnect = %v, launches = %d", err, launches.Load())
	}
	_, err = runner.RunTracked(ctx, policyOperator, id, command, allowTrackedCommand)
	if err == nil || errors.As(err, &refusal) || launches.Load() != 1 {
		t.Fatalf("duplicate reservation = %v, launches = %d", err, launches.Load())
	}
}

func TestTrackedCommandStopDuringResolution(t *testing.T) {
	ctx := testContext(t)
	resolving, release := make(chan struct{}), make(chan struct{})
	var launches atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
		close(resolving)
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
	runner, stopper, id := trackedCommandServices(t, ctx, mux)
	command := workspace.Command{Argv: []string{"app"}, AttemptID: "stop-first"}
	done := make(chan error, 1)
	go func() {
		_, err := runner.RunTracked(ctx, policyOperator, id, command, allowTrackedCommand)
		done <- err
	}()
	awaitTrackedCommand(t, ctx, resolving, "provider endpoint resolution")
	confirmed, err := stopper.StopAttempt(ctx, policyOperator, id, command.AttemptID)
	close(release)
	if err != nil || !confirmed {
		t.Fatalf("stop before reservation = %t, %v", confirmed, err)
	}
	if err := <-done; err == nil || ctx.Err() != nil || launches.Load() != 0 {
		t.Fatalf("fenced launch = %v (context %v), provider launches = %d", err, ctx.Err(), launches.Load())
	}
}

func TestTrackedCommandStopWhileHandlePending(t *testing.T) {
	ctx := testContext(t)
	posted, publishHandle := make(chan struct{}), make(chan struct{})
	var stops atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+endpointURL, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, map[string]string{"endpoint": "http://" + r.Host + "/execd"})
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		close(posted)
		select {
		case <-publishHandle:
			// Disconnect after init; only provider stop status can confirm exit.
			writeEvent(t, w, `{"type":"init","text":"exact-handle"}`)
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("DELETE /execd/command", func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("id"); got != "exact-handle" {
			t.Errorf("interrupt handle = %q", got)
		}
		stops.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /execd/command/status/exact-handle", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(t, w, http.StatusOK, map[string]any{"id": "exact-handle", "finished_at": time.Now().UTC()})
	})
	runner, stopper, id := trackedCommandServices(t, ctx, mux)
	command := workspace.Command{Argv: []string{"app"}, AttemptID: "handle-pending"}
	done := make(chan error, 1)
	go func() {
		_, err := runner.RunTracked(ctx, policyOperator, id, command, allowTrackedCommand)
		done <- err
	}()
	awaitTrackedCommand(t, ctx, posted, "provider command submission")
	confirmed, err := stopper.StopAttempt(ctx, policyOperator, id, command.AttemptID)
	if err != nil || confirmed || stops.Load() != 0 {
		t.Errorf("stop before handle = %t, %v, provider stops = %d", confirmed, err, stops.Load())
	}
	close(publishHandle)
	var refusal *workspace.TrackedCommandNotSubmitted
	if err := <-done; err == nil || errors.As(err, &refusal) || ctx.Err() != nil || stops.Load() != 1 {
		t.Fatalf("launch after stop = %v (context %v), provider stops = %d", err, ctx.Err(), stops.Load())
	}
	confirmed, err = stopper.StopAttempt(ctx, policyOperator, id, command.AttemptID)
	if err != nil || !confirmed || stops.Load() != 1 {
		t.Fatalf("reconciled stop = %t, %v, provider stops = %d", confirmed, err, stops.Load())
	}
}

func allowTrackedCommand(context.Context) error { return nil }

func awaitTrackedCommand(t *testing.T, ctx context.Context, event <-chan struct{}, stage string) {
	t.Helper()
	select {
	case <-event:
	case <-ctx.Done():
		t.Fatalf("did not reach %s: %v", stage, ctx.Err())
	}
}
