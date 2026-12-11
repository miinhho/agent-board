package integration

import (
	"context"
	"net/http"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGatewayWorkspaceWithoutInboxOrExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, f.dir)
	const namespace = "red"
	createInstalledNamespaces(t, ctx, store, admin, namespace)
	user := identity.Actor{Namespace: namespace, Principal: addInstalledPrincipal(t, ctx, store, admin, "user", identity.User, namespace, access.Operator)}
	token := issueInstalledBearer(t, ctx, store, admin, "user", user.Principal)
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	_, workspace := f.workspaceProvider(func(*http.ServeMux) {})
	gatewayRPC, workspaceRPC := f.listener("gateway"), f.listener("workspace")
	doc := installedAccessDocument(authority, f.listener("access"))
	doc.Roles = append(doc.Roles, "gateway", "workspace")
	doc.Listeners["gateway"], doc.Listeners["workspace"] = gatewayRPC, workspaceRPC
	doc.Gateway, doc.Workspace = installedFields{"database": installedDatabase("gateway"), "upstream_ca": installedRootFile}, workspace
	f.start(ctx, f.writeJSON("selected.json", doc))
	gatewayConn := dialInstalledRPC(t, gatewayRPC.GRPC, f.clientTLS())
	workspaceConn := dialInstalledRPC(t, workspaceRPC.GRPC, f.clientTLS())
	ctx = rpcauth.Outgoing(ctx, token)
	_, err := gatewayv1.NewGatewayServiceClient(gatewayConn).ListCapabilities(ctx, &gatewayv1.ListCapabilitiesRequest{Namespace: user.Namespace}, grpc.WaitForReady(true))
	mustWork(t, err)
	_, err = workspacev1.NewWorkspaceServiceClient(workspaceConn).GetWorkspace(ctx, &workspacev1.GetWorkspaceRequest{Namespace: user.Namespace, WorkspaceId: "missing"}, grpc.WaitForReady(true))
	if status.Code(err) != codes.NotFound {
		t.Fatalf("Workspace lookup returned %v; want NotFound", err)
	}
	for _, conn := range []*grpc.ClientConn{gatewayConn, workspaceConn} {
		_, err = inboxv1.NewInboxServiceClient(conn).Claim(ctx, &inboxv1.ClaimRequest{Namespace: namespace, SubscriptionId: "missing"})
		assertInstalledRPCCode(t, err, codes.Unimplemented)
		_, err = executionv1.NewExecutionServiceClient(conn).GetTask(ctx, &executionv1.GetTaskRequest{Namespace: namespace, TaskId: "missing"})
		assertInstalledRPCCode(t, err, codes.Unimplemented)
	}
}
