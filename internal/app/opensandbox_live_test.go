package app

import (
	"context"
	"crypto/rand"
	"errors"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"os"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLiveOpenSandboxLifecycle(t *testing.T) {
	image := os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_IMAGE")
	if image == "" {
		t.Skip("set AGENT_BOARD_TEST_OPENSANDBOX_IMAGE to opt into the live lifecycle probe")
	}
	endpoint, key := os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_URL"), os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_KEY")
	if endpoint == "" || key == "" {
		t.Fatal("live lifecycle test requires AGENT_BOARD_TEST_OPENSANDBOX_URL and AGENT_BOARD_TEST_OPENSANDBOX_KEY")
	}
	ownerToken, otherToken := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	owner := identity.Actor{Namespace: "sandbox-test", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	other := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "other", Kind: identity.User}}
	settings := fixtureAdmission(serviceSettings{
		DataDir:   t.TempDir(),
		Workspace: &workspaceSettings{URL: endpoint, APIKey: key, AllowLoopbackHTTP: liveOpenSandboxLoopbackHTTP(), DefaultImage: image, DefaultTTL: "3m"},
	}, []fixtureCredential{{Token: ownerToken, Principal: owner}, {Token: otherToken, Principal: other}})
	client := workspacev1.NewWorkspaceServiceClient(testConnection(t, startRole(t, Workspace, settings)))
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ownerCtx := rpcauth.Outgoing(ctx, ownerToken)
	created, err := client.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: rand.Text()})
	mustWork(t, err)
	id := created.GetWorkspace().GetId()
	if id == "" {
		t.Fatal("CreateWorkspace did not return an ID")
	}
	deleteRequest := &workspacev1.DeleteWorkspaceRequest{Namespace: owner.Namespace, WorkspaceId: id}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := client.DeleteWorkspace(rpcauth.Outgoing(ctx, ownerToken), deleteRequest); err != nil {
			t.Error(err)
		}
	})

	get := &workspacev1.GetWorkspaceRequest{Namespace: owner.Namespace, WorkspaceId: id}
	awaitLiveSandbox(t, ctx, "Workspace to be running", func() bool {
		current, err := client.GetWorkspace(ownerCtx, get)
		mustWork(t, err)
		return current.GetWorkspace().GetState() == "Running"
	})
	command := &workspacev1.RunCommandRequest{Namespace: owner.Namespace, WorkspaceId: id, Argv: []string{"/bin/sh", "-c", "exit 23"}}
	if _, err := client.RunCommand(rpcauth.Outgoing(ctx, otherToken), command); status.Code(err) != codes.NotFound {
		t.Fatalf("non-owner command returned %v, want NotFound", err)
	}
	result, err := client.RunCommand(ownerCtx, command)
	mustWork(t, err)
	if result.GetExitCode() != 23 {
		t.Fatalf("sandbox exit code = %d, want 23", result.GetExitCode())
	}

	provider, err := opensandbox.New(opensandbox.Config{URL: endpoint, APIKey: key, AllowLoopbackHTTP: liveOpenSandboxLoopbackHTTP()})
	mustWork(t, err)
	underlying, err := provider.Find(ctx, id)
	mustWork(t, err)
	_, err = client.DeleteWorkspace(ownerCtx, deleteRequest)
	mustWork(t, err)
	awaitLiveSandbox(t, ctx, "OpenSandbox resource to disappear", func() bool {
		_, err := provider.Get(ctx, underlying.ID)
		if errors.Is(err, workspace.ErrNotFound) {
			return true
		}
		mustWork(t, err)
		return false
	})
}

func awaitLiveSandbox(t *testing.T, ctx context.Context, subject string, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", subject, ctx.Err())
		case <-ticker.C:
		}
	}
}

func liveOpenSandboxLoopbackHTTP() bool {
	return os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_ALLOW_LOOPBACK_HTTP") == "true"
}
