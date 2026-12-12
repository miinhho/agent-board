package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestInstalledWorkspacePinsProviderOriginAcrossRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	f := newInstalledFixture(t)
	store, bearer := openAccessFixture(t, ctx, f.dir)
	const ns = "provider-origin"
	_, err := store.CreateNamespace(ctx, bearer, ns, ns)
	mustWork(t, err)
	_, err = store.SetAssignment(ctx, bearer, "assign-operator", identity.Principal{Kind: identity.User, SubjectID: "admin"}, ns, access.Operator)
	mustWork(t, err)
	authority := store.AuthorityID()
	mustWork(t, store.Close())

	const collection = "/v1/sandboxes"
	const refKey = "agent-board-workspace"
	const key, rotatedKey = "control-a", "rotated-a"
	expires := time.Now().UTC().Add(time.Minute)
	sandbox := func(id string) map[string]any {
		return map[string]any{"id": id, "status": map[string]string{"state": "Running"}, "expiresAt": expires}
	}
	var creates, deletes, foreignCalls atomic.Int32
	var lostRef atomic.Pointer[string]
	var rotated atomic.Bool
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+collection, func(w http.ResponseWriter, r *http.Request) {
		if creates.Add(1) == 1 {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sandbox("bound"))
			return
		}
		var request struct{ Metadata map[string]string }
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Metadata[refKey] == "" {
			t.Errorf("missing create correlation metadata: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		ref := request.Metadata[refKey]
		lostRef.Store(&ref)
		http.Error(w, "lost create response", http.StatusBadGateway)
	})
	mux.HandleFunc("GET "+collection, func(w http.ResponseWriter, r *http.Request) {
		filter, err := url.ParseQuery(r.URL.Query().Get("metadata"))
		ref := lostRef.Load()
		if err != nil || ref == nil || filter.Get(refKey) != *ref {
			t.Errorf("recovery did not use the original create reference: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		recovered := sandbox("recovered")
		recovered["metadata"] = map[string]string{refKey: *ref}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{recovered}})
	})
	mux.HandleFunc("GET "+collection+"/bound", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(sandbox("bound"))
	})
	mux.HandleFunc("DELETE "+collection+"/bound", func(w http.ResponseWriter, _ *http.Request) {
		deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	a := f.serveTrustedEndpoint("provider-a.pem", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want := key
		if rotated.Load() {
			want = rotatedKey
		}
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != want {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	b := f.serveTrustedEndpoint("provider-b.pem", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		foreignCalls.Add(1)
		http.NotFound(w, r)
	}))
	accessRPC, workRPC := f.listener("access"), f.listener("workspace")
	doc := installedAccessDocument(authority, accessRPC)
	doc.Roles = append(doc.Roles, "workspace")
	doc.Listeners["workspace"] = workRPC
	doc.Workspace = installedFields{"database": installedDatabase("workspace"),
		"create_limits": installedFields{"approved_images": []string{"fixture"}, "max_ttl": "1m"}}
	manifestFor := func(name, origin, ca, credential string) string {
		file := name + "-credentials.json"
		f.writeJSON(file, installedFields{"origin": origin, "api_key": credential})
		doc.Workspace["provider"] = installedFields{"name": config.WorkspaceProviderName, "origin": origin,
			"ca": ca, "execd_ca": ca, "api_key_file": file}
		return f.writeJSON(name+".json", doc)
	}
	pathA := manifestFor("a", a.URL, "provider-a.pem", key)
	pathB := manifestFor("b", b.URL, "provider-b.pem", "control-b")
	pathRotated := manifestFor("rotated", a.URL, "provider-a.pem", rotatedKey)
	stop := f.start(ctx, pathA)
	user := rpcauth.Outgoing(ctx, bearer)
	conn := dialInstalledRPC(t, workRPC.GRPC, f.clientTLS())
	policy := workspacev1.NewWorkspaceCreatePolicyServiceClient(conn)
	spaces := workspacev1.NewWorkspaceServiceClient(conn)
	zero := int64(0)
	_, err = policy.SetCreatePolicy(user, &workspacev1.SetCreatePolicyRequest{Namespace: ns, RequestId: "policy", ExpectedRevision: &zero,
		Spec: &workspacev1.CreatePolicySpec{DefaultImage: "fixture", AllowedImages: []string{"fixture"}, DefaultTtl: durationpb.New(time.Minute), MaxTtl: durationpb.New(time.Minute)}}, grpc.WaitForReady(true))
	mustWork(t, err)
	bound, err := spaces.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "bound"})
	mustWork(t, err)
	lost := &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "lost"}
	_, err = spaces.CreateWorkspace(user, lost)
	assertInstalledRPCCode(t, err, codes.FailedPrecondition)
	stop()

	if got := app.StartManifest(ctx, pathB, nil); got != "workspace-provider-mismatch" {
		t.Fatalf("foreign provider startup = %q", got)
	}
	if foreignCalls.Load() != 0 {
		t.Fatalf("foreign provider received %d requests", foreignCalls.Load())
	}
	rotated.Store(true)
	stop = f.start(ctx, pathRotated)
	id := bound.GetWorkspace().GetId()
	got, err := spaces.GetWorkspace(user, &workspacev1.GetWorkspaceRequest{Namespace: ns, WorkspaceId: id}, grpc.WaitForReady(true))
	mustWork(t, err)
	if got.GetWorkspace().GetId() != id || got.GetWorkspace().GetState() != "Running" {
		t.Fatalf("original binding was not usable: %v", got)
	}
	if _, err := spaces.CreateWorkspace(user, lost); err != nil || creates.Load() != 2 {
		t.Fatalf("ambiguous create replay: %v, %d POSTs", err, creates.Load())
	}
	deleteBound := &workspacev1.DeleteWorkspaceRequest{Namespace: ns, WorkspaceId: id}
	_, err = spaces.DeleteWorkspace(user, deleteBound)
	mustWork(t, err)
	stop()
	f.start(ctx, pathRotated)
	_, err = spaces.DeleteWorkspace(user, deleteBound, grpc.WaitForReady(true))
	mustWork(t, err)
	if deletes.Load() != 1 {
		t.Fatalf("confirmed deletion replay sent %d provider DELETEs", deletes.Load())
	}
}
