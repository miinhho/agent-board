package app

import (
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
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
	provider := workflowProvider(t, nil, nil, &calls)
	t.Cleanup(provider.Close)
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Workspace: &workspaceSettings{URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
	}, []fixtureCredential{{ownerToken, owner}, {operatorToken, operator}, {workerToken, worker}}, operator, other)
	client := workspacev1.NewWorkspaceServiceClient(testConnection(t, startRole(t, Workspace, cfg)))
	ownerCtx := rpcauth.Outgoing(t.Context(), ownerToken)
	created, err := client.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: "create-for-discovery"})
	mustWork(t, err)
	request := &workspacev1.ListWorkspacesRequest{Namespace: owner.Namespace, PageSize: 1}
	page, err := client.ListWorkspaces(ownerCtx, request)
	mustWork(t, err)
	if entries := page.GetWorkspaces(); len(entries) != 1 || entries[0].GetId() != created.GetWorkspace().GetId() || entries[0].GetImage() != "test:image" || entries[0].GetRecordedExpiresAt() == nil || page.GetNextAfterWorkspaceId() != "" {
		t.Fatalf("unexpected workspace binding page: %v", page)
	}
	page, err = client.ListWorkspaces(rpcauth.Outgoing(t.Context(), operatorToken), request)
	mustWork(t, err)
	if len(page.GetWorkspaces()) != 0 {
		t.Fatalf("operator listed another owner's workspace: %v", page)
	}
	if _, err := client.ListWorkspaces(rpcauth.Outgoing(t.Context(), workerToken), request); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("workload listed workspaces: %v", err)
	}
	request.Namespace = other.Namespace
	page, err = client.ListWorkspaces(ownerCtx, request)
	mustWork(t, err)
	if len(page.GetWorkspaces()) != 0 {
		t.Fatalf("owner listed a binding from another namespace: %v", page)
	}
	if _, err := client.ListWorkspaces(rpcauth.Outgoing(t.Context(), operatorToken), request); status.Code(err) != codes.PermissionDenied {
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
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Workspace: &workspaceSettings{
		URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image", AllowedImages: []string{"other:image"},
	}}, []fixtureCredential{{token, owner}})
	client := workspacev1.NewWorkspaceServiceClient(testConnection(t, startRole(t, Workspace, cfg)))
	ctx := rpcauth.Outgoing(t.Context(), token)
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
