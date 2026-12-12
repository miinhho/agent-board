package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc/codes"
)

func TestTrackedWorkspaceDelegationBindsNamespace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	f := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, f.dir)
	const namespace = "blue"
	createInstalledNamespaces(t, ctx, store, admin, namespace, "red")
	owner := identity.Actor{Namespace: namespace, Principal: addInstalledPrincipal(t, ctx, store, admin, "owner", identity.User, namespace, access.Operator)}
	worker := addInstalledPrincipal(t, ctx, store, admin, "execution", identity.Workload, namespace, access.Member)
	for _, p := range []identity.Principal{owner.Principal, worker} {
		_, err := store.SetAssignment(ctx, admin, "red-"+p.SubjectID, p, "red", access.Member)
		mustWork(t, err)
	}
	ownerBearer := issueInstalledBearer(t, ctx, store, admin, "owner", owner.Principal)
	workloadBearer := issueInstalledBearer(t, ctx, store, admin, "execution", worker)
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	var providerCalls atomic.Int32
	_, provider := f.workspaceProvider(func(mux *http.ServeMux) {
		mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
			providerCalls.Add(1)
			var command installedWorkflowCommand
			if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
				t.Error(err)
				return
			}
			if len(command.Argv) != 1 || command.Argv[0] != "checked-command" {
				t.Errorf("unexpected provider argv: %q", command.Argv)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			if _, err := io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"tracked-handle\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n"); err != nil {
				t.Error(err)
			}
		})
	})
	workflow := f.workflow(authority, namespace, worker.SubjectID, workloadBearer, provider, true, false)
	workflow.start(f, ctx)
	workConn := dialInstalledRPC(t, workflow.workspace.GRPC, f.clientTLS())
	execConn := dialInstalledRPC(t, workflow.execution.GRPC, f.clientTLS())
	user := rpcauth.Outgoing(ctx, ownerBearer)
	configureInstalledWorkflow(t, user, owner, worker, workConn, execConn)
	created, err := workspacev1.NewWorkspaceServiceClient(workConn).CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{Namespace: namespace, OperationId: "protected"})
	mustWork(t, err)
	target := auth.TrackedTarget{Namespace: namespace, Workspace: created.GetWorkspace().GetId(), Attempt: "attempt"}
	peer := dialInstalledRPC(t, workflow.privateWorkspace.server.GRPC, f.peerClientTLS(workflow.privateWorkspace))
	client := grpctransport.NewTrackedWorkspaceClient(peer)
	other := owner
	other.Namespace = "red"
	grant, err := workflow.grants.IssueRun(other, worker.SubjectID, target.Workspace, target.Attempt, time.Now())
	mustWork(t, err)
	launch := command.TrackedLaunch{Target: target, Grant: grant, Bearer: workloadBearer, Argv: []string{"checked-command"}}
	_, err = client.Launch(ctx, launch)
	assertInstalledRPCCode(t, err, codes.PermissionDenied)
	stop, err := workflow.grants.IssueStop(other, worker.SubjectID, target.Workspace, target.Attempt, time.Now())
	mustWork(t, err)
	_, err = client.Stop(ctx, command.TrackedStop{Target: target, Grant: stop})
	assertInstalledRPCCode(t, err, codes.PermissionDenied)
	if providerCalls.Load() != 0 {
		t.Fatal("wrong-namespace grant reached the provider")
	}
	launch.Grant, err = workflow.grants.IssueRun(owner, worker.SubjectID, target.Workspace, target.Attempt, time.Now())
	mustWork(t, err)
	result, err := client.Launch(ctx, launch)
	mustWork(t, err)
	if result.Refusal != 0 || result.ExitCode != 0 || providerCalls.Load() != 1 {
		t.Fatalf("correct grant did not execute exactly once: result=%+v launches=%d", result, providerCalls.Load())
	}
}
