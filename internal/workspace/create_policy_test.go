package workspace_test

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

var policyOperator = identity.Actor{Namespace: "west", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}

func TestManagedCreatePolicyRestart(t *testing.T) {
	runWorkspaceStores(t, testManagedCreatePolicyRestart)
}

func testManagedCreatePolicyRestart(t *testing.T, db storeFixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	oldExpiry := time.Now().UTC().Add(time.Minute)
	newExpiry := oldExpiry.Add(time.Minute)
	var posts atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		switch posts.Add(1) {
		case 1:
			readCreate(t, r, "ubuntu:test", 60)
			writeSandbox(t, w, http.StatusCreated, "Running", oldExpiry)
		case 2, 3:
			readCreate(t, r, "debian:test", 120)
			writeJSON(t, w, http.StatusCreated, map[string]any{"id": "new-sandbox", "status": map[string]string{"state": "Running"}, "expiresAt": newExpiry})
		default:
			t.Error("unexpected provider create")
			http.Error(w, "unexpected create", http.StatusInternalServerError)
		}
	})
	mux.HandleFunc("GET "+lifecycleURL+"/"+providerID, func(w http.ResponseWriter, r *http.Request) {
		checkControl(t, r)
		writeSandbox(t, w, http.StatusOK, "Running", oldExpiry)
	})
	provider := newProvider(t, mux)
	oldReq := workspace.CreateRequest{OperationID: "existing", Image: "ubuntu:test", TTL: time.Minute}
	limits := managedPolicyLimits()
	store, svc := db.policyService(t, ctx, provider, limits)
	requireError(t, store.SetProvider(ctx, "opensandbox"), nil)
	initial, err := svc.GetCreatePolicy(ctx, policyOperator)
	requireError(t, err, nil)
	if initial.Revision != 0 {
		t.Fatalf("fresh store has a creation policy: %+v", initial)
	}
	_, err = svc.Create(ctx, owner, workspace.CreateRequest{OperationID: "missing-policy", Image: oldReq.Image, TTL: oldReq.TTL})
	requireError(t, err, workspace.ErrCreatePolicyUnavailable)
	setInitial := policyMutation("init", 0, ubuntuPolicy())
	wrongNamespace, workload := policyOperator, policyOperator
	wrongNamespace.Namespace = "east"
	workload.Kind = identity.Workload
	for _, denied := range []identity.Actor{owner, wrongNamespace, workload} {
		_, err = svc.SetCreatePolicy(ctx, denied, setInitial)
		requireError(t, err, workspace.ErrCreatePolicyDenied)
		_, err = svc.GetCreatePolicy(ctx, denied)
		requireError(t, err, workspace.ErrCreatePolicyDenied)
	}
	_, err = svc.SetCreatePolicy(ctx, policyOperator, workspace.SetCreatePolicyRequest{RequestID: "missing-revision", Policy: ubuntuPolicy()})
	requireError(t, err, workspace.ErrInvalidArgument)
	bad := ubuntuPolicy()
	bad.AllowedImages = append(bad.AllowedImages, "unapproved:test")
	_, err = svc.SetCreatePolicy(ctx, policyOperator, policyMutation("outside-limits", 0, bad))
	requireError(t, err, workspace.ErrInvalidArgument)

	receipt, err := svc.SetCreatePolicy(ctx, policyOperator, setInitial)
	requireError(t, err, nil)
	if receipt.Namespace != owner.Namespace || receipt.ExpectedRevision != 0 || receipt.Policy.Revision != 1 {
		t.Fatalf("invalid initial policy receipt: %+v", receipt)
	}
	old, err := svc.Create(ctx, owner, oldReq)
	requireError(t, err, nil)
	_, err = svc.SetCreatePolicy(ctx, policyOperator, policyMutation("init", 0, debianPolicy()))
	requireError(t, err, workspace.ErrCreatePolicyRequest)
	_, err = svc.SetCreatePolicy(ctx, policyOperator, policyMutation("stale", 0, debianPolicy()))
	requireError(t, err, workspace.ErrCreatePolicyRevision)
	edit, err := svc.SetCreatePolicy(ctx, policyOperator, policyMutation("edit", 1, debianPolicy()))
	requireError(t, err, nil)
	assertRecordedExpiry(t, ctx, svc, old.ID, oldExpiry)
	_, err = svc.Create(ctx, owner, workspace.CreateRequest{OperationID: "removed-image", Image: oldReq.Image})
	requireError(t, err, workspace.ErrInvalidArgument)
	created, err := svc.Create(ctx, owner, workspace.CreateRequest{OperationID: "new-defaults"})
	requireError(t, err, nil)
	if created.Image != "debian:test" || !created.ExpiresAt.Equal(newExpiry) || created.ID == old.ID {
		t.Fatalf("new creation did not use edited defaults: %+v", created)
	}
	closeManagedPolicy(t, store, svc)

	limits.ApprovedImages = []string{"debian:test"}
	reopened, replacement := db.policyService(t, ctx, provider, limits)
	defer closeManagedPolicy(t, reopened, replacement)
	if err := reopened.SetProvider(ctx, "different-provider"); err == nil {
		t.Fatal("restart lost the provider binding")
	}
	current, err := replacement.GetCreatePolicy(ctx, policyOperator)
	requireError(t, err, nil)
	if !reflect.DeepEqual(current, edit.Policy) || current.Revision != 2 {
		t.Fatalf("policy did not survive restart: %+v", current)
	}
	// An exact committed receipt outranks both the current revision and narrowed deployment bounds.
	recovered, err := replacement.SetCreatePolicy(ctx, policyOperator, setInitial)
	requireError(t, err, nil)
	if !reflect.DeepEqual(recovered, receipt) {
		t.Fatalf("recovered the wrong mutation: %+v", recovered)
	}
	replayed, err := replacement.Create(ctx, owner, oldReq)
	requireError(t, err, nil)
	if replayed != old {
		t.Fatalf("edit changed the old binding or expiry: %+v", replayed)
	}
	assertRecordedExpiry(t, ctx, replacement, old.ID, oldExpiry)
	_, err = replacement.Create(ctx, owner, workspace.CreateRequest{OperationID: "after-restart"})
	requireError(t, err, nil)
	if posts.Load() != 3 {
		t.Fatalf("provider POSTs = %d, want one per new reservation", posts.Load())
	}

	// A deployment can tighten its bounds without turning an existing policy
	// into a manifest default, including for explicit, otherwise valid input.
	limits.MaxTTL = time.Minute
	stricterStore, stricter := db.policyService(t, ctx, provider, limits)
	defer closeManagedPolicy(t, stricterStore, stricter)
	_, err = stricter.Create(ctx, owner, workspace.CreateRequest{OperationID: "above-new-cap", Image: "debian:test", TTL: time.Minute})
	requireError(t, err, workspace.ErrCreatePolicyUnavailable)
	if posts.Load() != 3 {
		t.Fatal("an out-of-bounds persisted policy reached the provider")
	}
}

func TestManagedCreatePolicyEditDuringProviderCreate(t *testing.T) {
	runWorkspaceStores(t, testManagedCreatePolicyEditDuringProviderCreate)
}

func testManagedCreatePolicyEditDuringProviderCreate(t *testing.T, db storeFixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	expiry := time.Now().UTC().Add(time.Minute)
	started := make(chan string, 1)
	finishPost := make(chan struct{})
	releasePost := sync.OnceFunc(func() { close(finishPost) })
	var posts, finds atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		switch posts.Add(1) {
		case 1:
			started <- readCreate(t, r, "ubuntu:test", 60)
			select {
			case <-finishPost:
			case <-ctx.Done():
			}
			http.Error(w, "response lost", http.StatusBadGateway)
		case 2:
			readCreate(t, r, "debian:test", 120)
			writeSandbox(t, w, http.StatusCreated, "Running", expiry)
		default:
			t.Error("replay submitted another provider create")
			http.Error(w, "unexpected POST", http.StatusInternalServerError)
		}
	})
	var providerRef atomic.Pointer[string]
	mux.HandleFunc("GET "+lifecycleURL, func(w http.ResponseWriter, r *http.Request) {
		finds.Add(1)
		checkControl(t, r)
		filter, err := url.ParseQuery(r.URL.Query().Get("metadata"))
		ref := providerRef.Load()
		if err != nil || ref == nil || filter.Get(metadataKey) != *ref {
			t.Errorf("reconcile used a different reference: %q", filter.Get(metadataKey))
		}
		writeJSON(t, w, http.StatusOK, map[string]any{"items": []map[string]any{{
			"id": providerID, "status": map[string]string{"state": "Running"}, "expiresAt": expiry,
			"metadata": map[string]string{metadataKey: filter.Get(metadataKey)},
		}}})
	})
	provider := newProvider(t, mux)
	firstStore, svc := db.policyService(t, ctx, provider, managedPolicyLimits())
	defer closeManagedPolicy(t, firstStore, svc)
	secondStore, editor := db.policyService(t, ctx, provider, managedPolicyLimits())
	defer closeManagedPolicy(t, secondStore, editor)
	defer releasePost()
	_, err := editor.SetCreatePolicy(ctx, policyOperator, policyMutation("initial", 0, ubuntuPolicy()))
	requireError(t, err, nil)

	oldReq := workspace.CreateRequest{OperationID: "in-flight", Image: "ubuntu:test", TTL: time.Minute}
	oldReply := make(chan error, 1)
	go func() {
		_, err := svc.Create(ctx, owner, oldReq)
		oldReply <- err
	}()
	var reference string
	select {
	case reference = <-started:
	case <-ctx.Done():
		t.Fatal("provider POST did not start")
	}
	providerRef.Store(&reference)

	// The policy write and reconciliation both have to finish before the POST can return.
	_, err = editor.SetCreatePolicy(ctx, policyOperator, policyMutation("edit", 1, debianPolicy()))
	requireError(t, err, nil)
	conflicting := oldReq
	conflicting.TTL = 59 * time.Second
	_, err = editor.Create(ctx, owner, conflicting)
	requireError(t, err, workspace.ErrCreateConflict)
	got, err := editor.Create(ctx, owner, oldReq)
	requireError(t, err, nil)
	if got.ID != reference || got.Image != oldReq.Image || !got.ExpiresAt.Equal(expiry) {
		t.Fatalf("reconciled a different reservation: %+v", got)
	}
	if posts.Load() != 1 || finds.Load() != 1 {
		t.Fatalf("before POST reply: provider POSTs = %d, Finds = %d", posts.Load(), finds.Load())
	}
	_, err = editor.Create(ctx, owner, workspace.CreateRequest{OperationID: "after-edit"})
	requireError(t, err, nil)
	releasePost()
	select {
	case err := <-oldReply:
		requireError(t, err, workspace.ErrCreateUnknown)
	case <-ctx.Done():
		t.Fatal("original create did not return")
	}
	if posts.Load() != 2 {
		t.Fatalf("provider POSTs = %d, want two distinct reservations", posts.Load())
	}
}

func assertRecordedExpiry(t *testing.T, ctx context.Context, svc *workspace.PolicyService, id string, expiry time.Time) {
	t.Helper()
	bindings, _, err := svc.List(ctx, owner, "", 100)
	requireError(t, err, nil)
	for _, binding := range bindings {
		if binding.ID == id {
			if !binding.RecordedExpiresAt.Equal(expiry) {
				t.Fatalf("binding %s recorded expiry = %s, want %s", id, binding.RecordedExpiresAt, expiry)
			}
			return
		}
	}
	t.Fatalf("binding %s missing from Workspace inventory", id)
}

func TestManagedCreatePolicyConcurrentRevision(t *testing.T) {
	runWorkspaceStores(t, testManagedCreatePolicyConcurrentRevision)
}

func testManagedCreatePolicyConcurrentRevision(t *testing.T, db storeFixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	a, first := db.policyService(t, ctx, nil, managedPolicyLimits())
	defer closeManagedPolicy(t, a, first)
	b, second := db.policyService(t, ctx, nil, managedPolicyLimits())
	defer closeManagedPolicy(t, b, second)
	start := make(chan struct{})
	results := make(chan error, 2)
	for i, svc := range []*workspace.PolicyService{first, second} {
		go func() {
			<-start
			_, err := svc.SetCreatePolicy(ctx, policyOperator, policyMutation(fmt.Sprint(i), 0, ubuntuPolicy()))
			results <- err
		}()
	}
	close(start)
	one, two := <-results, <-results
	if one != nil {
		one, two = two, one
	}
	requireError(t, one, nil)
	requireError(t, two, workspace.ErrCreatePolicyRevision)
}

func managedPolicyLimits() workspace.CreatePolicyLimits {
	return workspace.CreatePolicyLimits{ApprovedImages: []string{"ubuntu:test", "debian:test"}, MaxTTL: 10 * time.Minute, ApprovedCommandMaxTTL: 10 * time.Minute}
}

func ubuntuPolicy() workspace.Config {
	return workspace.Config{DefaultImage: "ubuntu:test", AllowedImages: []string{"ubuntu:test", "debian:test"}, DefaultTTL: time.Minute, MaxTTL: 3 * time.Minute}
}

func debianPolicy() workspace.Config {
	return workspace.Config{DefaultImage: "debian:test", AllowedImages: []string{"debian:test"}, DefaultTTL: 2 * time.Minute, MaxTTL: 2 * time.Minute}
}

func policyMutation(id string, revision int64, cfg workspace.Config) workspace.SetCreatePolicyRequest {
	return workspace.SetCreatePolicyRequest{RequestID: id, ExpectedRevision: &revision, Policy: cfg}
}

func (f storeFixture) policyService(t *testing.T, ctx context.Context, provider workspace.Provider, limits workspace.CreatePolicyLimits) (durableStore, *workspace.PolicyService) {
	t.Helper()
	var store interface {
		durableStore
		workspace.PolicyStore
	}
	var err error
	if f.driver == "sqlite" {
		store, err = workspacestorage.OpenSQLiteWithCreatePolicy(ctx, f.dsn)
	} else {
		store, err = workspacestorage.OpenServerStoreWithCreatePolicy(ctx, f.driver, f.dsn)
	}
	requireError(t, err, nil)
	t.Cleanup(func() { closeWorkspace(t, store) })
	operator := func(_ context.Context, actor identity.Actor) (bool, error) {
		return actor == policyOperator, nil
	}
	svc, err := workspace.NewPolicyService(store, provider, limits, operator)
	if err != nil {
		closeWorkspace(t, store)
		t.Fatal(err)
	}
	return store, svc
}

func closeManagedPolicy(t *testing.T, store durableStore, svc *workspace.PolicyService) {
	t.Helper()
	svc.StopObservers()
	closeWorkspace(t, store)
}
