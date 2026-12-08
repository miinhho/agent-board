package workspace_test

import (
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/workspace"
)

func TestAmbiguousCreateReconcilesAcrossRestart(t *testing.T) {
	ctx := testContext(t)
	expiry := time.Now().UTC().Add(time.Minute)
	var creates, searches atomic.Int32
	var reference atomic.Pointer[string]
	var visible atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		creates.Add(1)
		ref := readCreate(t, r, policy.DefaultImage, 60)
		reference.Store(&ref)
		http.Error(w, "gateway lost provider reply", http.StatusBadGateway)
	})
	mux.HandleFunc("GET "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		searches.Add(1)
		checkControl(t, r)
		filter, err := url.ParseQuery(r.URL.Query().Get("metadata"))
		ref := reference.Load()
		if err != nil || ref == nil || filter.Get(metadataKey) != *ref {
			t.Errorf("unexpected provider reconciliation metadata: %q", r.URL.RawQuery)
			http.Error(w, "wrong metadata", http.StatusBadRequest)
			return
		}
		items := []map[string]any{}
		for i := range visible.Load() {
			id := providerID
			if i != 0 {
				id = "duplicate-provider-sandbox"
			}
			items = append(items, map[string]any{
				"id": id, "status": map[string]string{"state": "Running"}, "expiresAt": expiry,
				"metadata": map[string]string{metadataKey: *ref},
			})
		}
		writeJSON(t, w, http.StatusOK, map[string]any{"items": items})
	})
	mux.HandleFunc("GET "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
		checkControl(t, r)
		writeSandbox(t, w, http.StatusOK, "Running", expiry)
	})
	provider := newProvider(t, mux)
	path := filepath.Join(t.TempDir(), "recovery.db")
	store, service := openWorkspace(t, path, provider)
	req := workspace.CreateRequest{OperationID: "attempt-create"}
	_, err := service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrCreateUnknown)
	closeWorkspace(t, store)

	store, service = openWorkspace(t, path, provider)
	conflicting := req
	conflicting.TTL = 2 * time.Minute
	_, err = service.Create(ctx, owner, conflicting)
	requireError(t, err, workspace.ErrCreateConflict)
	_, err = service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrCreateUnknown)
	visible.Store(2)
	_, err = service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrCreateUnknown)
	visible.Store(1)
	got, err := service.Create(ctx, owner, req)
	if err != nil || got.ID == "" || !got.ExpiresAt.Equal(expiry) || got.State != "Running" {
		t.Fatalf("reconciled create = %+v, %v", got, err)
	}
	closeWorkspace(t, store)

	_, service = openWorkspace(t, path, provider)
	read, err := service.Get(ctx, owner, got.ID)
	if err != nil || read != got {
		t.Fatalf("get bound workspace after another restart = %+v, %v; want %+v", read, err, got)
	}
	if creates.Load() != 1 || searches.Load() != 3 {
		t.Fatalf("provider operations: create=%d, reconcile=%d; want 1 and 3", creates.Load(), searches.Load())
	}
}

func TestConcurrentCreateDoesNotResubmitMutation(t *testing.T) {
	ctx := testContext(t)
	started := make(chan struct{})
	release := make(chan struct{})
	var creates atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		if creates.Add(1) != 1 {
			t.Error("concurrent request submitted another provider mutation")
			http.Error(w, "duplicate", http.StatusConflict)
			return
		}
		close(started)
		select {
		case <-release:
			writeSandbox(t, w, http.StatusCreated, "Running", time.Now().UTC().Add(time.Minute))
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("GET "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, map[string]any{"items": []any{}})
	})
	_, service := openWorkspace(t, filepath.Join(t.TempDir(), "concurrent.db"), newProvider(t, mux))
	req := workspace.CreateRequest{OperationID: "identical-create"}
	first := make(chan error, 1)
	go func() {
		got, err := service.Create(ctx, owner, req)
		if err == nil && got.ID == "" {
			err = errors.New("successful create omitted workspace ID")
		}
		first <- err
	}()
	select {
	case <-started:
	case err := <-first:
		t.Fatalf("first creation returned before reaching provider: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err := service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrCreateUnknown)
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
}
