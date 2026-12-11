package app

import (
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"strings"
	"testing"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGatewayWorkspaceWithoutInboxOrExecution(t *testing.T) {
	token := strings.Repeat("t", 32)
	user := identity.Actor{Namespace: "t", Principal: identity.Principal{Kind: identity.User, SubjectID: "u"}}
	settings := fixtureAdmission(serviceSettings{
		DataDir:   t.TempDir(),
		Gateway:   &gatewaySettings{},
		Workspace: &workspaceSettings{URL: "http://127.0.0.1:1", AllowLoopbackHTTP: true, DefaultImage: "test:image"},
		Inbox:     &inboxSettings{LeaseDuration: "ignore disabled config"},
		Execution: &executionSettings{InboxAddress: "ignore disabled config"},
	}, []fixtureCredential{{Token: token, Principal: user}})
	conn := testConnection(t, startRole(t, "gateway,workspace", settings))
	ctx := rpcauth.Outgoing(t.Context(), token)
	_, err := gatewayv1.NewGatewayServiceClient(conn).ListCapabilities(ctx, &gatewayv1.ListCapabilitiesRequest{Namespace: user.Namespace})
	mustWork(t, err)
	_, err = workspacev1.NewWorkspaceServiceClient(conn).GetWorkspace(ctx, &workspacev1.GetWorkspaceRequest{Namespace: user.Namespace, WorkspaceId: "missing"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("Workspace lookup returned %v; want NotFound", err)
	}
	_, err = inboxv1.NewInboxServiceClient(conn).Claim(ctx, &inboxv1.ClaimRequest{Namespace: user.Namespace, SubscriptionId: "missing"})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("disabled Inbox handled the call: %v", err)
	}
	_, err = executionv1.NewExecutionServiceClient(conn).GetTask(ctx, &executionv1.GetTaskRequest{Namespace: user.Namespace, TaskId: "missing"})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("disabled Execution handled the call: %v", err)
	}
}
