package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/miinhho/agent-board/internal/access"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestCancelRunCancelsWorkspaceProviderStream(t *testing.T) {
	for _, tc := range []struct{ name, binding string }{
		{"local", "local"}, {"split", "split"}, {"delayed-init", "split"}, {"missing-handle", "local"},
		{"exit-write-failure", "split"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			streams := make(chan workspaceCommandStream, 1)
			release := make(chan struct{})
			interrupts := make(chan struct{}, 4)
			statusAvailable := make(chan struct{})
			initAllowed, exitAllowed := make(chan struct{}), make(chan struct{})
			if tc.name != "delayed-init" {
				close(initAllowed)
			}
			handle := "opaque-provider-command"
			if tc.name == "missing-handle" {
				handle = ""
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			f := newInstalledFixture(t)
			workspace := registerWorkspaceStreamProvider(t, f, streams, release, interrupts, statusAvailable, initAllowed, exitAllowed, handle)
			defer close(release)
			store, admin := openAccessFixture(t, ctx, f.dir)
			const namespace = "stream-cancel"
			createInstalledNamespaces(t, ctx, store, admin, namespace)
			owner := identity.Actor{Namespace: namespace, Principal: addInstalledPrincipal(t, ctx, store, admin, "owner", identity.User, namespace, access.Operator)}
			worker := addInstalledPrincipal(t, ctx, store, admin, "worker", identity.Workload, namespace, access.Member)
			ownerToken := issueInstalledBearer(t, ctx, store, admin, "owner", owner.Principal)
			workerToken := issueInstalledBearer(t, ctx, store, admin, "worker", worker)
			authority := store.AuthorityID()
			mustWork(t, store.Close())
			workflow := f.workflow(authority, namespace, worker.SubjectID, workerToken, workspace, tc.binding == "split", false)
			workflow.start(f, ctx)
			executionConn := dialInstalledRPC(t, workflow.execution.GRPC, f.clientTLS())
			workspaceConn := dialInstalledRPC(t, workflow.workspace.GRPC, f.clientTLS())
			space := workspacev1.NewWorkspaceServiceClient(workspaceConn)
			execution := executionv1.NewExecutionServiceClient(executionConn)
			ownerCtx := rpcauth.Outgoing(ctx, ownerToken)
			configureInstalledWorkflow(t, ownerCtx, owner, worker, workspaceConn, executionConn)
			created, err := space.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: "stream-workspace"})
			mustWork(t, err)
			task, err := execution.CreateTask(ownerCtx, &executionv1.CreateTaskRequest{Namespace: owner.Namespace, OperationId: "stream-task", Spec: &executionv1.TaskSpec{
				WorkspaceId: created.GetWorkspace().GetId(), Argv: []string{"program"},
				Schedule:    &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
				MaxFailures: 2,
				RunTimeout:  durationpb.New(2 * time.Minute), AttemptTimeout: durationpb.New(2 * time.Minute),
			}})
			mustWork(t, err)
			// Install the fault before Workspace can start recording the command.
			var faultDB *sql.DB
			if tc.name == "exit-write-failure" {
				faultDB, err = sql.Open("sqlite", filepath.Join(f.dir, "workspace", "workspace.sqlite"))
				mustWork(t, err)
				defer func() { mustWork(t, faultDB.Close()) }()
				// FAIL preserves the trigger's witness but rejects the exit
				// update. No other Workspace or Execution write is faulted.
				_, err = faultDB.ExecContext(ctx, `CREATE TABLE test_exit_fault (attempt TEXT);
						CREATE TRIGGER reject_exit BEFORE UPDATE OF exited ON workspace_attempt_commands
						WHEN NEW.exited = 1 BEGIN
							INSERT INTO test_exit_fault VALUES (NEW.attempt_id);
							SELECT RAISE(FAIL, 'injected exit evidence write failure');
						END;`)
				mustWork(t, err)
			}
			started, err := execution.StartRun(ownerCtx, &executionv1.StartRunRequest{Namespace: owner.Namespace, TaskId: task.GetTask().GetId(), OperationId: "stream-run"})
			mustWork(t, err)
			runID := started.GetRun().GetId()

			var stream workspaceCommandStream
			select {
			case stream = <-streams:
			case <-ctx.Done():
				t.Fatal("timed out waiting for the provider to flush its command stream")
			}
			if stream.command.Env["AGENT_BOARD_RUN_ID"] != runID || stream.command.Env["AGENT_BOARD_ATTEMPT_ID"] == "" {
				t.Fatalf("provider stream does not belong to Run %s: %+v", runID, stream.command)
			}
			select {
			case err := <-stream.canceled:
				t.Fatalf("provider request ended before CancelRun: %v", err)
			default:
			}
			if tc.name == "missing-handle" || tc.name == "exit-write-failure" {
				close(exitAllowed)
				untilInstalledExecution(t, ctx, func() bool {
					current, err := execution.GetRun(ownerCtx, &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: runID})
					mustWork(t, err)
					if current.GetRun().GetState() == "failed" {
						t.Fatal("command reported a successful exit but Execution failed its Run")
					}
					return current.GetRun().GetState() == "succeeded"
				})
				attempts, err := execution.ListAttempts(ownerCtx, &executionv1.ListAttemptsRequest{Namespace: owner.Namespace, RunId: runID})
				mustWork(t, err)
				if len(attempts.GetAttempts()) != 1 || attempts.GetAttempts()[0].GetId() != stream.command.Env["AGENT_BOARD_ATTEMPT_ID"] {
					t.Fatalf("expected one successful attempt for the original command: %v", attempts.GetAttempts())
				}
				if faultDB != nil {
					untilInstalledExecution(t, ctx, func() bool {
						var rejected bool
						err := faultDB.QueryRowContext(ctx, `SELECT EXISTS (
							SELECT 1 FROM test_exit_fault f JOIN workspace_attempt_commands c ON c.attempt_id = f.attempt
							WHERE c.workspace_id = ? AND c.attempt_id = ? AND c.exited = 0)`,
							created.GetWorkspace().GetId(), attempts.GetAttempts()[0].GetId()).Scan(&rejected)
						mustWork(t, err)
						return rejected
					})
				}
				return
			}

			canceled, err := execution.CancelRun(ownerCtx, &executionv1.CancelRunRequest{Namespace: owner.Namespace, RunId: runID})
			mustWork(t, err)
			if state := canceled.GetRun().GetState(); state != "canceled" {
				t.Fatalf("CancelRun returned %q, want canceled", state)
			}
			if state := canceled.GetRun().GetCommandStop(); state != "pending" {
				t.Fatalf("provider cannot confirm termination: command_stop=%q", state)
			}
			if tc.name == "delayed-init" {
				// Exceed the former post-disconnect grace period. Only the
				// original accepted provider stream can deliver a stop handle.
				select {
				case <-time.After(1500 * time.Millisecond):
				case err := <-stream.canceled:
					t.Fatalf("lost the accepted command before its init frame: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				close(initAllowed)
			}
			select {
			case err := <-stream.canceled:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("provider request ended with %v, want context cancellation", err)
				}
			case <-ctx.Done():
				t.Fatal("provider request was not canceled after CancelRun")
			}
			select {
			case <-interrupts:
			case <-ctx.Done():
				t.Fatal("provider never received the command-specific interrupt")
			}
			close(statusAvailable)
			untilInstalledExecution(t, ctx, func() bool {
				current, err := execution.GetRun(ownerCtx, &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: runID})
				mustWork(t, err)
				return current.GetRun().GetCommandStop() == "confirmed" && current.GetRun().GetState() == "canceled"
			})
			current, err := execution.GetRun(ownerCtx, &executionv1.GetRunRequest{Namespace: owner.Namespace, RunId: runID})
			mustWork(t, err)
			var streamed executionv1.Run
			mustWork(t, proto.Unmarshal(readRunBytes(t, ownerCtx, execution, owner.Namespace, runID, executionv1.RunPart_RUN_PART_FULL), &streamed))
			if current.GetRun().GetCommandStop() != "confirmed" || !proto.Equal(current.GetRun(), &streamed) {
				t.Fatalf("full stream differs from confirmed cancellation: unary=%v stream=%v", current.GetRun(), &streamed)
			}
		})
	}
}

type workspaceCommandStream struct {
	command  installedWorkflowCommand
	canceled <-chan error
}

func registerWorkspaceStreamProvider(t *testing.T, f *installedFixture, streams chan<- workspaceCommandStream, release <-chan struct{}, interrupts chan<- struct{}, statusAvailable, initAllowed, exitAllowed <-chan struct{}, handle string) installedFields {
	t.Helper()
	_, fields := f.workspaceProvider(func(mux *http.ServeMux) {
		mux.HandleFunc("DELETE /execd/command", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("id") != handle {
				http.Error(w, "wrong command", http.StatusNotFound)
				return
			}
			interrupts <- struct{}{}
			w.WriteHeader(http.StatusNoContent)
		})
		mux.HandleFunc("GET /execd/command/status/"+handle, func(w http.ResponseWriter, _ *http.Request) {
			select {
			case <-statusAvailable:
				if err := json.NewEncoder(w).Encode(map[string]any{"id": handle, "running": false, "finished_at": time.Now().UTC()}); err != nil {
					t.Error(err)
				}
			default:
				http.NotFound(w, nil)
			}
		})
		mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
			var command struct {
				installedWorkflowCommand
				Timeout int64 `json:"timeout"`
			}
			if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
				t.Errorf("decode provider command: %v", err)
				http.Error(w, "invalid command", http.StatusBadRequest)
				return
			}
			if command.Timeout <= 0 || command.Timeout > (2*time.Minute).Milliseconds() {
				t.Errorf("provider command not bounded by the Attempt lifetime: timeout=%d ms", command.Timeout)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			if _, err := io.WriteString(w, ": accepted\n\n"); err != nil {
				t.Errorf("write provider stream: %v", err)
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Errorf("flush provider stream: %v", err)
				return
			}
			canceled := make(chan error, 1)
			select {
			case streams <- workspaceCommandStream{command: command.installedWorkflowCommand, canceled: canceled}:
			case <-release:
				return
			}
			select {
			case <-initAllowed:
			case <-r.Context().Done():
				canceled <- r.Context().Err()
				return
			case <-release:
				return
			}
			if _, err := io.WriteString(w, "data: {\"type\":\"init\",\"text\":\""+handle+"\"}\n\n"); err != nil {
				t.Error(err)
				return
			}
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-r.Context().Done():
				canceled <- r.Context().Err()
			case <-release:
			case <-exitAllowed:
				if _, err := io.WriteString(w, "data: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n"); err != nil {
					t.Error(err)
				}
			}
		})
	})
	return fields
}
