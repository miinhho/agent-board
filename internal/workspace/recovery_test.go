package workspace_test

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
)

func TestRejectedCreateCanRetryAcrossRestart(t *testing.T) {
	runWorkspaceStores(t, testRejectedCreateCanRetryAcrossRestart)
}

func testRejectedCreateCanRetryAcrossRestart(t *testing.T, db storeFixture) {
	ctx := testContext(t)
	var creates atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		readCreate(t, r, policy.DefaultImage, 60)
		if creates.Add(1) == 1 {
			writeJSON(t, w, http.StatusUnauthorized, map[string]string{"code": "UNAUTHORIZED", "message": "invalid control credential"})
			return
		}
		writeSandbox(t, w, http.StatusCreated, "Running", time.Now().UTC().Add(time.Minute))
	})
	mux.HandleFunc("GET "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		t.Error("retry after rejection searched for a sandbox that was never created")
		http.Error(w, "unexpected reconciliation", http.StatusInternalServerError)
	})
	provider := newProvider(t, mux)
	store, service := db.service(t, provider)
	req := workspace.CreateRequest{OperationID: "retry-rejected-create"}
	_, err := service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrCreateRejected)
	closeWorkspace(t, store)

	_, service = db.service(t, provider)
	got, err := service.Create(ctx, owner, req)
	if err != nil || got.ID == "" || creates.Load() != 2 {
		t.Fatalf("retry after reopening database = %+v, %v; provider creates = %d, want 2", got, err, creates.Load())
	}
}

func TestCreateTTLMinimumDoesNotConsumeOperation(t *testing.T) {
	ctx := testContext(t)
	var creates atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		creates.Add(1)
		readCreate(t, r, policy.DefaultImage, 60)
		writeSandbox(t, w, http.StatusCreated, "Running", time.Now().UTC().Add(time.Minute))
	})
	provider := newProvider(t, mux)
	store, service := openWorkspace(t, filepath.Join(t.TempDir(), "ttl.db"), provider)
	config := policy
	config.DefaultTTL = 59 * time.Second
	_, err := workspace.NewService(store, provider, config)
	requireError(t, err, workspace.ErrInvalidArgument)

	req := workspace.CreateRequest{OperationID: "correct-short-ttl", TTL: 59 * time.Second}
	_, err = service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrInvalidArgument)
	if creates.Load() != 0 {
		t.Fatal("invalid TTL reached the provider")
	}

	req.TTL = time.Minute
	got, err := service.Create(ctx, owner, req)
	if err != nil || got.ID == "" || creates.Load() != 1 {
		t.Fatalf("create with corrected TTL = %+v, %v; provider creates = %d, want 1", got, err, creates.Load())
	}
}

func TestAmbiguousCreateReconcilesAcrossRestart(t *testing.T) {
	runWorkspaceStores(t, testAmbiguousCreateReconcilesAcrossRestart)
}

func testAmbiguousCreateReconcilesAcrossRestart(t *testing.T, db storeFixture) {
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
	store, service := db.service(t, provider)
	req := workspace.CreateRequest{OperationID: "attempt-create"}
	_, err := service.Create(ctx, owner, req)
	requireError(t, err, workspace.ErrCreateUnknown)
	closeWorkspace(t, store)

	store, service = db.service(t, provider)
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

	_, service = db.service(t, provider)
	read, err := service.Get(ctx, owner, got.ID)
	if err != nil || read != got {
		t.Fatalf("get bound workspace after another restart = %+v, %v; want %+v", read, err, got)
	}
	if creates.Load() != 1 || searches.Load() != 3 {
		t.Fatalf("provider operations: create=%d, reconcile=%d; want 1 and 3", creates.Load(), searches.Load())
	}
}

type lookupMissBarrier struct {
	workspace.Store
	missed  chan<- struct{}
	proceed <-chan struct{}
}

func (b lookupMissBarrier) FindOperation(ctx context.Context, actor identity.Principal, id string) (workspace.Record, error) {
	record, err := b.Store.FindOperation(ctx, actor, id)
	if errors.Is(err, workspace.ErrNotFound) {
		select {
		case b.missed <- struct{}{}:
		case <-ctx.Done():
			return workspace.Record{}, ctx.Err()
		}
		select {
		case <-b.proceed:
		case <-ctx.Done():
			return workspace.Record{}, ctx.Err()
		}
	}
	return record, err
}

func TestConcurrentCreateDoesNotResubmitMutation(t *testing.T) {
	runWorkspaceStores(t, testConcurrentCreateDoesNotResubmitMutation)
}

func testConcurrentCreateDoesNotResubmitMutation(t *testing.T, db storeFixture) {
	ctx := testContext(t)
	started := make(chan string, 1)
	release := make(chan struct{})
	var creates atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		if creates.Add(1) != 1 {
			t.Error("concurrent request submitted another provider mutation")
			http.Error(w, "duplicate", http.StatusConflict)
			return
		}
		started <- readCreate(t, r, policy.DefaultImage, 60)
		select {
		case <-release:
			writeSandbox(t, w, http.StatusCreated, "Running", time.Now().UTC().Add(time.Minute))
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("GET "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		writeJSON(t, w, http.StatusOK, map[string]any{"items": []any{}})
	})
	provider := newProvider(t, mux)
	missed, proceed := make(chan struct{}), make(chan struct{})
	req := workspace.CreateRequest{OperationID: "identical-create"}
	type result struct {
		space workspace.Workspace
		err   error
	}
	results := make(chan result, 2)
	var stores [2]durableStore
	for i := range stores {
		store := db.open(t)
		stores[i] = store
		service, err := workspace.NewService(lookupMissBarrier{store, missed, proceed}, provider, policy)
		requireError(t, err, nil)
		go func() {
			space, err := service.Create(ctx, owner, req)
			results <- result{space, err}
		}()
	}
	for range stores {
		select {
		case <-missed:
		case <-ctx.Done():
			t.Fatal("both callers did not miss the initial lookup:", ctx.Err())
		}
	}
	close(proceed)
	var providerReference string
	select {
	case providerReference = <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case loser := <-results:
		requireError(t, loser.err, workspace.ErrCreateUnknown)
	case <-ctx.Done():
		t.Fatal("competing reservation did not return while provider create was pending:", ctx.Err())
	}
	close(release)
	var winner result
	select {
	case winner = <-results:
		requireError(t, winner.err, nil)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, store := range stores {
		closeWorkspace(t, store)
	}
	reopened := db.open(t)
	record, err := reopened.FindOperation(ctx, owner, req.OperationID)
	requireError(t, err, nil)
	if creates.Load() != 1 || record.ID != providerReference || record.ID != winner.space.ID || record.ProviderID != providerID {
		t.Fatalf("mutation count=%d reference=%q winner=%+v durable record=%+v", creates.Load(), providerReference, winner.space, record)
	}
}
