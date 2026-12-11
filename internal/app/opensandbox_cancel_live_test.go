package app

import (
	"context"
	"crypto/rand"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"os"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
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

	verifyLiveSandboxCancellation(t, &workspaceSettings{URL: endpoint, APIKey: key, AllowLoopbackHTTP: liveOpenSandboxLoopbackHTTP(), DefaultImage: image, DefaultTTL: "4m"}, "Running")
}

func verifyLiveSandboxCancellation(t *testing.T, cfg *workspaceSettings, runningState string) {
	t.Helper()
	owner := identity.Actor{Namespace: "live-cancel", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	ownerToken, workerToken := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	settings := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Inbox: &inboxSettings{},
		Workspace:           cfg,
		WorkspaceDelegation: rand.Text() + rand.Text(),
		Execution:           &executionSettings{},
	}, []fixtureCredential{{Token: ownerToken, Principal: owner}, {Token: workerToken, Principal: worker}})
	fixtureExecutionWorkload(&settings, owner, workload{SubjectID: worker.SubjectID, Token: workerToken})
	inboxServer, workspaceServer := startRole(t, Inbox, settings), startRole(t, Workspace, settings)
	settings.Execution.InboxAddress = inboxServer.listener.Addr().String()
	settings.Execution.WorkspaceAddress = workspaceServer.listener.Addr().String()
	space := workspacev1.NewWorkspaceServiceClient(testConnection(t, workspaceServer))
	execution := executionv1.NewExecutionServiceClient(testConnection(t, startRole(t, Execution, settings)))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ownerCtx := rpcauth.Outgoing(ctx, ownerToken)
	created, err := space.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: rand.Text()})
	mustWork(t, err)
	workspaceID := created.GetWorkspace().GetId()
	if workspaceID == "" {
		t.Fatal("CreateWorkspace did not return an ID")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := space.DeleteWorkspace(rpcauth.Outgoing(ctx, ownerToken), &workspacev1.DeleteWorkspaceRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID}); err != nil {
			t.Error(err)
		}
	})
	awaitLiveSandbox(t, ctx, "cancellation probe Workspace to be running", func() bool {
		current, err := space.GetWorkspace(ownerCtx, &workspacev1.GetWorkspaceRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID})
		mustWork(t, err)
		return current.GetWorkspace().GetState() == runningState
	})

	marker := "/tmp/agent-board-cancel-" + rand.Text()
	// Keep the shell as sleep's parent and record both identities together.
	const program = `set -eu
start_time() {
    IFS= read -r stat < "/proc/$1/stat"
    set -- ${stat##*) }
    printf '%s\n' "${20}"
}
marker=$1
sleep 180 &
child=$!
printf '%s %s\n%s %s\n' "$$" "$(start_time "$$")" "$child" "$(start_time "$child")" > "$marker.tmp"
mv "$marker.tmp" "$marker"
wait "$child"`
	start := func(marker string) string {
		task, err := execution.CreateTask(ownerCtx, &executionv1.CreateTaskRequest{Namespace: owner.Namespace, OperationId: rand.Text(), Spec: &executionv1.TaskSpec{
			WorkspaceId: workspaceID, Argv: []string{"/bin/sh", "-c", program, "cancel-probe", marker},
			Schedule:   &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
			RunTimeout: durationpb.New(120 * time.Second), AttemptTimeout: durationpb.New(120 * time.Second),
		}})
		mustWork(t, err)
		started, err := execution.StartRun(ownerCtx, &executionv1.StartRunRequest{Namespace: owner.Namespace, TaskId: task.GetTask().GetId(), OperationId: rand.Text()})
		mustWork(t, err)
		return started.GetRun().GetId()
	}
	runID := start(marker)
	unrelated := marker + "-other"
	start(unrelated)
	getRun := &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: runID}
	const (
		markerMissing = 20
		processAlive  = 21
		processExited = 22
	)
	// RunCommand exposes only an exit code; use distinct codes for a verified
	// process match, a verified exit, and failure to read the evidence.
	probe := func(ctx context.Context, marker, target, phase string) int32 {
		result, err := space.RunCommand(ctx, &workspacev1.RunCommandRequest{Namespace: owner.Namespace, WorkspaceId: workspaceID, Argv: []string{"/bin/sh", "-c", `
if [ ! -f "$1" ]; then exit 20; fi
{
    read -r shell shell_start && read -r child child_start
} < "$1" || exit 23
case "$2" in
    shell) pid=$shell; start=$shell_start ;;
    child) pid=$child; start=$child_start ;;
    *) exit 23 ;;
esac
case "$pid" in ''|*[!0-9]*) exit 23;; esac
check_parent=false
if [ "$2" = child ] && [ "$3" = initial ]; then check_parent=true; fi
case "$start" in ''|*[!0-9]*) exit 23;; esac
test -r /proc/self/stat || exit 23
if ! stat=$(cat "/proc/$pid/stat" 2>/dev/null); then
    if [ -d "/proc/$pid" ]; then exit 23; fi
    exit 22
fi
set -- ${stat##*) }
if [ "$#" -lt 20 ]; then exit 23; fi
if [ "${20}" != "$start" ] || [ "$1" = Z ] || [ "$1" = X ]; then exit 22; fi
# Field 4 (parent PID) is the second field after stripping pid and comm.
if "$check_parent" && [ "$2" != "$shell" ]; then exit 23; fi
exit 21`, "cancel-observer", marker, target, phase}})
		mustWork(t, err)
		return result.GetExitCode()
	}
	awaitProcess := func(marker, target string) {
		awaitLiveSandbox(t, ctx, target+" PID and start time before cancellation", func() bool {
			switch code := probe(ownerCtx, marker, target, "initial"); code {
			case markerMissing:
				return false
			case processAlive:
				return true
			default:
				t.Fatalf("%s %s not observed running before cancellation: probe exit %d", target, marker, code)
				return false
			}
		})
	}
	awaitProcess(marker, "shell")
	awaitProcess(marker, "child")
	awaitProcess(unrelated, "shell")
	before, err := execution.GetRun(ownerCtx, getRun)
	mustWork(t, err)
	if before.GetRun().GetState() != "running" {
		t.Fatalf("before cancellation Run %s = %s, want running", runID, before.GetRun().GetState())
	}
	t.Logf("Workspace %s Run %s: independent probes matched the target shell, its child and an unrelated shell by PID and start time", workspaceID, runID)

	// A stop RPC has a five-second confirmation window. Allow a retry and
	// independent process probes without waiting for the command's own timeout.
	observationCtx, stop := context.WithTimeout(rpcauth.Outgoing(t.Context(), ownerToken), 12*time.Second)
	defer stop()
	requested := time.Now()
	request := &executionv1.CancelRunRequest{Namespace: owner.Namespace, RunId: runID}
	awaitLiveSandbox(t, observationCtx, "CancelRun to confirm the command stop", func() bool {
		canceled, err := execution.CancelRun(observationCtx, request)
		mustWork(t, err)
		run := canceled.GetRun()
		if run.GetState() != "canceled" {
			t.Fatalf("CancelRun returned %s, want canceled", run.GetState())
		}
		switch run.GetCommandStop() {
		case "confirmed":
			return true
		case "pending":
			t.Logf("Run %s stop remains pending; retrying CancelRun for the same Run", runID)
			return false
		default:
			t.Fatalf("Run %s cancellation returned unexpected command_stop=%q", runID, run.GetCommandStop())
			return false
		}
	})
	current, err := execution.GetRun(observationCtx, getRun)
	mustWork(t, err)
	if current.GetRun().GetState() != "canceled" || current.GetRun().GetCommandStop() != "confirmed" {
		t.Fatalf("after cancellation Run %s: state=%s command_stop=%q", runID, current.GetRun().GetState(), current.GetRun().GetCommandStop())
	}
	var shellExited, childExited bool
	awaitLiveSandbox(t, observationCtx, "target shell and its observed child to exit", func() bool {
		observeExit := func(target string, exited *bool) {
			if *exited {
				return
			}
			switch code := probe(observationCtx, marker, target, "stopped"); code {
			case processExited:
				t.Logf("Run %s: observed target %s exit after %s", runID, target, time.Since(requested))
				*exited = true
			case processAlive:
			default:
				t.Fatalf("could not observe the target %s after cancellation: probe exit %d", target, code)
			}
		}
		observeExit("shell", &shellExited)
		observeExit("child", &childExited)
		return shellExited && childExited
	})
	if code := probe(observationCtx, unrelated, "shell", "stopped"); code != processAlive {
		t.Fatalf("unrelated shell did not survive cancellation: probe exit %d", code)
	}
	t.Logf("Run %s canceled: target shell and its observed child exited by %s, and the unrelated shell still matches", runID, time.Since(requested))
}
