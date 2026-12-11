package grpctransport_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestWorkspaceDiscoveryRPCIsOwnerScoped(t *testing.T) {
	owner := identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	operator := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	other := owner
	other.Namespace = "other"
	ownerToken, operatorToken, workerToken := strings.Repeat("u", 32), strings.Repeat("o", 32), strings.Repeat("w", 32)
	var calls atomic.Int64
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPost || r.URL.Path != "/v1/sandboxes" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(map[string]any{
			"id": "sandbox", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Hour),
		}); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(provider.Close)
	client := workspaceReceiver(t, provider.URL, []auth.Credential{
		{Token: ownerToken, Principal: owner.Principal},
		{Token: operatorToken, Principal: operator.Principal},
		{Token: workerToken, Principal: worker.Principal},
	}, map[string]identity.Membership{
		owner.Namespace: {Members: []identity.Principal{owner.Principal, operator.Principal, worker.Principal}, Operators: []identity.Principal{operator.Principal}},
		other.Namespace: {Members: []identity.Principal{other.Principal}},
	})
	ctx := wireTestContext(t)
	ownerCtx := rpcauth.Outgoing(ctx, ownerToken)
	created, err := client.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: "create-for-discovery"})
	check(t, err)
	request := &workspacev1.ListWorkspacesRequest{Namespace: owner.Namespace, PageSize: 1}
	page, err := client.ListWorkspaces(ownerCtx, request)
	check(t, err)
	if entries := page.GetWorkspaces(); len(entries) != 1 || entries[0].GetId() != created.GetWorkspace().GetId() || entries[0].GetImage() != "test:image" || entries[0].GetRecordedExpiresAt() == nil || page.GetNextAfterWorkspaceId() != "" {
		t.Fatalf("unexpected workspace binding page: %v", page)
	}
	page, err = client.ListWorkspaces(rpcauth.Outgoing(ctx, operatorToken), request)
	check(t, err)
	if len(page.GetWorkspaces()) != 0 {
		t.Fatalf("operator listed another owner's workspace: %v", page)
	}
	if _, err := client.ListWorkspaces(rpcauth.Outgoing(ctx, workerToken), request); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("workload listed workspaces: %v", err)
	}
	request.Namespace = other.Namespace
	page, err = client.ListWorkspaces(ownerCtx, request)
	check(t, err)
	if len(page.GetWorkspaces()) != 0 {
		t.Fatalf("owner listed a binding from another namespace: %v", page)
	}
	if _, err := client.ListWorkspaces(rpcauth.Outgoing(ctx, operatorToken), request); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unadmitted user listed a namespace: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("discovery contacted the provider: %d calls including create", calls.Load())
	}
}

func TestWorkspaceCreateUnknownRPCPreservesOperation(t *testing.T) {
	var creates atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		creates.Add(1)
		http.Error(w, "lost create response", http.StatusBadGateway)
	})
	mux.HandleFunc("GET /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	})
	provider := httptest.NewServer(mux)
	t.Cleanup(provider.Close)
	owner := identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	token := strings.Repeat("u", 32)
	client := workspaceReceiver(t, provider.URL, []auth.Credential{{Token: token, Principal: owner.Principal}}, map[string]identity.Membership{
		owner.Namespace: {Members: []identity.Principal{owner.Principal}},
	}, "other:image")
	ctx := rpcauth.Outgoing(wireTestContext(t), token)
	request := &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: "lost-reply"}
	for range 2 {
		_, err := client.CreateWorkspace(ctx, request)
		problem := status.Convert(err)
		if problem.Code() != codes.FailedPrecondition || len(problem.Details()) != 1 {
			t.Fatalf("ambiguous create returned %v with details %v", err, problem.Details())
		}
		if _, ok := problem.Details()[0].(*workspacev1.CreateWorkspaceOutcomeUnknown); !ok {
			t.Fatalf("unexpected detail: %T", problem.Details()[0])
		}
	}
	request.Image = "other:image"
	if _, err := client.CreateWorkspace(ctx, request); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("changed create args did not return conflict: %v", err)
	}
	if creates.Load() != 1 {
		t.Fatalf("ambiguous operation issued %d provider creates", creates.Load())
	}
}

func workspaceReceiver(t *testing.T, url string, callers []auth.Credential, memberships map[string]identity.Membership, allowedImages ...string) workspacev1.WorkspaceServiceClient {
	t.Helper()
	store, err := workspacestorage.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "workspace.sqlite"))
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	provider, err := opensandbox.New(opensandbox.Config{URL: url, AllowLoopbackHTTP: true})
	check(t, err)
	service, err := workspace.NewService(store, provider, workspace.Config{
		DefaultImage: "test:image", AllowedImages: allowedImages, DefaultTTL: 15 * time.Minute, MaxTTL: time.Hour,
	})
	check(t, err)
	t.Cleanup(service.StopObservers)
	server, policy := configuredWireServer(t, callers, memberships)
	workspacev1.RegisterWorkspaceServiceServer(server, grpctransport.NewWorkspaceServer(service, nil, policy))
	conn, _ := connectWireServer(t, server, insecure.NewCredentials())
	return workspacev1.NewWorkspaceServiceClient(conn)
}
