package app

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestLiveOpenSandboxCancelRunProcess(t *testing.T) {
	image := os.Getenv("AGENT_BOARD_TEST_CANCEL_IMAGE")
	if image == "" {
		t.Skip("set AGENT_BOARD_TEST_CANCEL_IMAGE to a disposable Linux image with /bin/sh, procfs and coreutils")
	}
	endpoint, key := os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_URL"), os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_KEY")
	if endpoint == "" || key == "" {
		t.Fatal("live cancellation test requires AGENT_BOARD_TEST_OPENSANDBOX_URL and AGENT_BOARD_TEST_OPENSANDBOX_KEY")
	}

	owner := identity.Principal{TenantID: "live-cancel", SubjectID: "owner", Kind: identity.User}
	worker := identity.Principal{TenantID: owner.TenantID, SubjectID: "worker", Kind: identity.Workload}
	ownerToken, workerToken := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	settings := serviceSettings{
		DataDir: t.TempDir(), Inbox: &inboxSettings{},
		Workspace:           &workspaceSettings{URL: endpoint, APIKey: key, DefaultImage: image, DefaultTTL: "4m"},
		WorkspaceDelegation: rand.Text() + rand.Text(),
		Credentials:         []auth.Credential{{Token: ownerToken, Principal: owner}, {Token: workerToken, Principal: worker}},
		Execution: &executionSettings{Workloads: map[string]map[string]workload{
			owner.TenantID: {owner.SubjectID: {SubjectID: worker.SubjectID, Token: workerToken}},
		}},
	}
	inboxServer, workspaceServer := startRole(t, Inbox, settings), startRole(t, Workspace, settings)
	settings.Execution.InboxAddress = inboxServer.listener.Addr().String()
	settings.Execution.WorkspaceAddress = workspaceServer.listener.Addr().String()
	space := workspacev1.NewWorkspaceServiceClient(testConnection(t, workspaceServer))
	execution := executionv1.NewExecutionServiceClient(testConnection(t, startRole(t, Execution, settings)))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ownerCtx := outgoingCredential(ctx, ownerToken)
	created, err := space.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{OperationId: rand.Text()})
	mustWork(t, err)
	workspaceID := created.GetWorkspace().GetId()
	if workspaceID == "" {
		t.Fatal("CreateWorkspace did not return an ID")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := space.DeleteWorkspace(outgoingCredential(ctx, ownerToken), &workspacev1.DeleteWorkspaceRequest{WorkspaceId: workspaceID}); err != nil {
			t.Error(err)
		}
	})
	awaitLiveSandbox(t, ctx, "cancellation probe Workspace to be running", func() bool {
		current, err := space.GetWorkspace(ownerCtx, &workspacev1.GetWorkspaceRequest{WorkspaceId: workspaceID})
		mustWork(t, err)
		return current.GetWorkspace().GetState() == "Running"
	})

	marker := "/tmp/agent-board-cancel-" + rand.Text()
	// The shell remains the parent of sleep. Record its PID and Linux start time
	// atomically so the observer can distinguish this process from a reused PID.
	const program = `set -eu
IFS= read -r stat < "/proc/$$/stat"
marker=$1
set -- ${stat##*) }
printf '%s %s\n' "$$" "${20}" > "$marker.tmp"
mv "$marker.tmp" "$marker"
sleep 180
:`
	task, err := execution.CreateTask(ownerCtx, &executionv1.CreateTaskRequest{OperationId: rand.Text(), Spec: &executionv1.TaskSpec{
		WorkspaceId: workspaceID, Argv: []string{"/bin/sh", "-c", program, "cancel-probe", marker},
		Schedule:   &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
		RunTimeout: durationpb.New(120 * time.Second), AttemptTimeout: durationpb.New(120 * time.Second),
	}})
	mustWork(t, err)
	started, err := execution.StartRun(ownerCtx, &executionv1.StartRunRequest{TaskId: task.GetTask().GetId(), OperationId: rand.Text()})
	mustWork(t, err)
	runID := started.GetRun().GetId()
	getRun := &executionv1.GetRunRequest{RunId: runID}
	const (
		markerMissing = 20
		processAlive  = 21
		processExited = 22
	)
	// RunCommand exposes only an exit code; use distinct codes for a verified
	// process match, a verified exit, and failure to read the evidence.
	observe := &workspacev1.RunCommandRequest{WorkspaceId: workspaceID, Argv: []string{"/bin/sh", "-c", `
if [ ! -f "$1" ]; then exit 20; fi
read -r pid start < "$1" || exit 23
if ! stat=$(cat "/proc/$pid/stat" 2>/dev/null); then
    if [ -d "/proc/$pid" ]; then exit 23; fi
    exit 22
fi
set -- ${stat##*) }
if [ "$#" -lt 20 ]; then exit 23; fi
if [ "${20}" != "$start" ] || [ "$1" = Z ] || [ "$1" = X ]; then exit 22; fi
exit 21`, "cancel-observer", marker}}
	awaitLiveSandbox(t, ctx, "independent Workspace command to observe the running shell", func() bool {
		result, err := space.RunCommand(ownerCtx, observe)
		mustWork(t, err)
		switch result.GetExitCode() {
		case markerMissing:
			return false
		case processAlive:
			return true
		default:
			t.Fatalf("shell was not observed running before cancellation: probe exit %d", result.GetExitCode())
			return false
		}
	})
	before, err := execution.GetRun(ownerCtx, getRun)
	mustWork(t, err)
	if before.GetRun().GetState() != "running" {
		t.Fatalf("before cancellation Run %s = %s, want running", runID, before.GetRun().GetState())
	}
	t.Logf("Workspace %s Run %s: independent probe matched the live shell PID and start time before cancellation", workspaceID, runID)

	observationCtx, stop := context.WithTimeout(ownerCtx, 5*time.Second)
	defer stop()
	requested := time.Now()
	canceled, err := execution.CancelRun(observationCtx, &executionv1.CancelRunRequest{RunId: runID})
	mustWork(t, err)
	if canceled.GetRun().GetState() != "canceled" {
		t.Fatalf("CancelRun returned %s, want canceled", canceled.GetRun().GetState())
	}
	current, err := execution.GetRun(observationCtx, getRun)
	mustWork(t, err)
	if current.GetRun().GetState() != "canceled" {
		t.Fatalf("after cancellation Run %s = %s, want canceled", runID, current.GetRun().GetState())
	}
	// Allow a short observation window, well below either natural timeout.
	until := time.Now().Add(time.Second)
	awaitLiveSandbox(t, observationCtx, "post-cancellation process observation", func() bool {
		result, err := space.RunCommand(observationCtx, observe)
		mustWork(t, err)
		switch result.GetExitCode() {
		case processExited:
			t.Logf("Run %s canceled: matching shell exited by %s after CancelRun was requested", runID, time.Since(requested))
			return true
		case processAlive:
			if time.Now().Before(until) {
				return false
			}
			t.Logf("Run %s canceled: matching shell still running %s after CancelRun was requested", runID, time.Since(requested))
			return true
		default:
			t.Fatalf("could not observe the shell after cancellation: probe exit %d", result.GetExitCode())
			return false
		}
	})
}
