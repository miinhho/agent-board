package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	workspaceexec "github.com/miinhho/agent-board/internal/transport/grpc/wire/workspaceexecutionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestBootstrapInstalledExecutionReassignmentAndCleanup(t *testing.T) {
	if !config.OTLPIncluded {
		t.Skip("requires the full build")
	}
	for _, split := range []bool{false, true} {
		name := "joined"
		if split {
			name = "split"
		}
		t.Run(name, func(t *testing.T) { testInstalledExecutionReassignment(t, split) })
	}
}

func testInstalledExecutionReassignment(t *testing.T, split bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	const ns = "red"
	fixture := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, fixture.dir)
	_, err := store.CreateNamespace(ctx, admin, "red", ns)
	mustWork(t, err)
	owner := addInstalledPrincipal(t, ctx, store, admin, "owner", identity.User, ns, access.Operator)
	other := addInstalledPrincipal(t, ctx, store, admin, "other", identity.User, ns, access.Member)
	a := addInstalledPrincipal(t, ctx, store, admin, "worker-a", identity.Workload, ns, access.Member)
	b := addInstalledPrincipal(t, ctx, store, admin, "worker-b", identity.Workload, ns, access.Member)
	issue := func(p identity.Principal) access.Issuance {
		out, err := store.IssueCredential(ctx, admin, "issue-"+p.SubjectID, p, func() (access.CredentialSpec, error) { return access.CredentialSpec{Label: p.SubjectID}, nil })
		mustWork(t, err)
		return out
	}
	ownerToken, otherToken, aToken, bToken := issue(owner), issue(other), issue(a), issue(b)
	authority := store.AuthorityID()
	mustWork(t, store.Close())

	traces, otlp := startInstalledExecutionTraceSink(fixture, ownerToken.Bearer, otherToken.Bearer, aToken.Bearer, bToken.Bearer, admin, "provider-key", installedPrivateTraceValue)

	var posts, deletes atomic.Int32
	var confirm atomic.Bool
	var commandA atomic.Value
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "provider-key" {
			t.Error("wrong provider credential")
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "test-sandbox", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Minute)})
	})
	mux.HandleFunc("GET /v1/sandboxes/test-sandbox/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"endpoint": "https://" + r.Host + "/execd"})
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		count := posts.Add(1)
		var command installedExecutionCommand
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
			t.Error(err)
			return
		}
		for _, value := range command.Env {
			if value == aToken.Bearer || value == bToken.Bearer {
				t.Error("Access bearer reached the provider")
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if count == 1 {
			commandA.Store(command)
			_, _ = io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"handle-a\"}\n\n")
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"handle-b\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":7}\n\n")
	})
	mux.HandleFunc("DELETE /execd/command", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("id") != "handle-a" {
			t.Error("stop did not target the persisted A handle")
		}
		deletes.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /execd/command/status/handle-a", func(w http.ResponseWriter, _ *http.Request) {
		if !confirm.Load() {
			http.NotFound(w, nil)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "handle-a", "finished_at": time.Now().UTC()})
	})
	const providerCA, providerKey = "provider-ca.pem", "provider-key.json"
	provider := fixture.serveTrustedEndpoint(providerCA, mux)
	fixture.writeJSON(providerKey, installedFields{"origin": provider.URL, "api_key": "provider-key"})
	workspace := installedFields{
		"database":      installedDatabase("workspace"),
		"create_limits": installedFields{"approved_images": []string{"fixture"}, "max_ttl": "1m"},
		"provider": installedFields{
			"name": config.WorkspaceProviderName, "origin": provider.URL,
			"ca": providerCA, "execd_ca": providerCA, "api_key_file": providerKey,
		},
	}
	grants := installedFields{}
	for i, purpose := range []string{"run", "stop"} {
		file := purpose + "-key.json"
		fixture.writeJSON(file, installedFields{"authority_id": authority, "purpose": purpose, "key": bytes.Repeat([]byte{byte(i + 1)}, 32)})
		grants[purpose+"_key_file"] = file
	}
	credentials := make([]installedFields, 0, 2)
	for _, worker := range []struct {
		id, bearer string
	}{{a.SubjectID, aToken.Bearer}, {b.SubjectID, bToken.Bearer}} {
		scope := config.WorkloadScope{Namespace: ns, WorkloadID: worker.id, Purpose: config.ExecutionLaunchPurpose}
		file := worker.id + "-bearer.json"
		fixture.writeJSON(file, installedFields{"authority_id": authority, "scope": scope, "bearer": worker.bearer})
		credentials = append(credentials, installedFields{"scope": scope, "bearer_file": file})
	}
	execution := installedFields{"database": installedDatabase("execution"), "credentials": credentials}
	adminRPC, workRPC, execRPC := fixture.listener("access"), fixture.listener("workspace"), fixture.listener("execution")
	accessDoc := installedAccessDocument(authority, adminRPC)
	accessDoc.Telemetry = otlp
	public := fixture.clientTLS()
	adminConn := dialInstalledRPC(t, adminRPC.GRPC, public)
	adminCtx := installedAdminContext(ctx, admin, authority)
	var stopAll, stopAccess, stopWork, stopExec func()
	var accessManifest, execManifest, privateWorkAddr string
	if split {
		workDecision := fixture.peer("workspace-decision")
		execDecision := fixture.peer("execution-decision")
		privateWork := fixture.peer("workspace-execution")
		privateWorkAddr = privateWork.server.GRPC
		accessDoc.Access["workspace_decision"] = workDecision.listenerFields()
		accessDoc.Access["execution_decision"] = execDecision.listenerFields()

		workDoc := newInstalledDocument(workRPC, workDecision.accessFields(authority, "workspace"), "workspace")
		workDoc.Listeners["workspace_execution"] = privateWork.listenerFields()
		workDoc.Workspace, workDoc.TrackedGrants, workDoc.Telemetry = workspace, grants, otlp
		execDoc := newInstalledDocument(execRPC, execDecision.accessFields(authority, "execution"), "execution")
		execution["workspace_peer"] = privateWork.targetFields()
		execution["workspace_client"] = privateWork.client
		execDoc.Execution, execDoc.TrackedGrants, execDoc.Telemetry = execution, grants, otlp

		accessManifest = fixture.writeJSON("access.json", accessDoc)
		workManifest := fixture.writeJSON("workspace.json", workDoc)
		execManifest = fixture.writeJSON("execution.json", execDoc)
		stopAccess = fixture.start(ctx, accessManifest)
		requireInstalledAdmin(t, adminCtx, accessv1.NewAccessServiceClient(adminConn))
		stopWork = fixture.start(ctx, workManifest)
		stopExec = fixture.start(ctx, execManifest)
	} else {
		accessDoc.Roles = append(accessDoc.Roles, "workspace", "execution")
		accessDoc.Listeners["workspace"] = workRPC
		accessDoc.Listeners["execution"] = execRPC
		accessDoc.Workspace, accessDoc.Execution, accessDoc.TrackedGrants = workspace, execution, grants
		accessManifest = fixture.writeJSON("joined.json", accessDoc)
		stopAll = fixture.start(ctx, accessManifest)
	}
	workConn := dialInstalledRPC(t, workRPC.GRPC, public)
	spaces, policies := workspacev1.NewWorkspaceServiceClient(workConn), workspacev1.NewWorkspaceCreatePolicyServiceClient(workConn)
	user := rpcauth.Outgoing(ctx, ownerToken.Bearer)
	zero := int64(0)
	_, err = policies.SetCreatePolicy(user, &workspacev1.SetCreatePolicyRequest{Namespace: ns, RequestId: "policy", ExpectedRevision: &zero,
		Spec: &workspacev1.CreatePolicySpec{DefaultImage: "fixture", AllowedImages: []string{"fixture"}, DefaultTtl: durationpb.New(time.Minute), MaxTtl: durationpb.New(time.Minute)}}, grpc.WaitForReady(true))
	mustWork(t, err)
	space, err := spaces.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "workspace"})
	mustWork(t, err)
	id := space.GetWorkspace().GetId()
	makeExecution := func() (wire.ExecutionServiceClient, wire.ExecutionWorkloadAssignmentServiceClient) {
		conn := dialInstalledRPC(t, execRPC.GRPC, public)
		return wire.NewExecutionServiceClient(conn), wire.NewExecutionWorkloadAssignmentServiceClient(conn)
	}
	exec, assign := makeExecution()
	set := func(revision int64, worker string) {
		_, err := assign.SetWorkloadAssignment(user, &wire.SetWorkloadAssignmentRequest{Namespace: ns, OwnerId: owner.SubjectID, WorkloadId: worker, RequestId: "assign-" + worker, ExpectedRevision: &revision}, grpc.WaitForReady(true))
		mustWork(t, err)
	}
	set(0, a.SubjectID)
	task, err := exec.CreateTask(user, &wire.CreateTaskRequest{Namespace: ns, OperationId: "task", Spec: &wire.TaskSpec{
		WorkspaceId: id, Argv: []string{"fixture-program"}, MaxFailures: 1, Schedule: &wire.Schedule{Kind: wire.ScheduleKind_SCHEDULE_KIND_MANUAL},
	}})
	mustWork(t, err)
	manual := func(op string) *wire.StartRunRequest {
		return &wire.StartRunRequest{Namespace: ns, TaskId: task.GetTask().GetId(), OperationId: op, Input: []byte(op)}
	}
	traceCaller := metadata.AppendToOutgoingContext(user, tracecontext.Header, installedExecutionParent,
		"tracestate", "vendor="+installedPrivateTraceValue, "baggage", "private="+installedPrivateTraceValue)
	old, err := exec.StartRun(traceCaller, manual("a"))
	mustWork(t, err)
	oldID := old.GetRun().GetId()
	workDBProbe := openInstalledSQLiteProbe(t, filepath.Join(fixture.dir, "workspace", "workspace.sqlite"))
	untilInstalledExecution(t, ctx, func() bool {
		var handle string
		return workDBProbe.QueryRowContext(ctx, `SELECT handle FROM workspace_attempt_commands WHERE workspace_id = ?`, id).Scan(&handle) == nil && handle == "handle-a"
	})
	read := &wire.ReadRunRequest{Namespace: ns, RunId: oldID, Part: wire.RunPart_RUN_PART_INPUT}
	if got := readInstalledRunBytes(t, user, exec, read); !bytes.Equal(got, []byte("a")) {
		t.Fatalf("authorized ReadRun returned %q", got)
	}
	blocked, err := exec.ReadRun(rpcauth.Outgoing(ctx, otherToken.Bearer), read)
	mustWork(t, err)
	chunk, err := blocked.Recv()
	if chunk != nil || status.Code(err) != codes.NotFound {
		t.Fatalf("other namespace member read Run bytes: %v %v", chunk, err)
	}
	if split {
		unauthenticated := workspaceexec.NewWorkspaceExecutionClient(dialInstalledRPC(t, privateWorkAddr, public))
		_, err := unauthenticated.Stop(ctx, &workspacev1.StopAttemptCommandRequest{Namespace: ns, WorkspaceId: id, AttemptId: "wrong-peer"})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("private Workspace accepted missing peer: %v", err)
		}
	}
	_, err = workspaceexec.NewWorkspaceExecutionClient(workConn).Stop(ctx, &workspacev1.StopAttemptCommandRequest{})
	assertInstalledRPCCode(t, err, codes.Unimplemented)
	set(1, b.SubjectID)
	management := accessv1.NewAccessManagementServiceClient(adminConn)
	_, err = management.RevokeCredential(adminCtx, &accessv1.RevokeCredentialRequest{RequestId: "revoke-a", Principal: &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_WORKLOAD, SubjectId: a.SubjectID}, CredentialId: aToken.Receipt.Event.Result.Credential.ID})
	mustWork(t, err)
	replay, err := exec.StartRun(user, manual("a"))
	mustWork(t, err)
	if replay.GetRun().GetId() != oldID || posts.Load() != 1 {
		t.Fatal("manual replay created or dispatched another Run")
	}
	stopped, err := exec.CancelRun(user, &wire.CancelRunRequest{Namespace: ns, RunId: oldID, SummaryOnly: true})
	mustWork(t, err)
	if stopped.GetSummary().GetCommandStop() != "pending" {
		t.Fatalf("stop was not pending without exit evidence: %v", stopped)
	}
	// A background claim may outlive CancelRun. Wait for the interrupt and
	// durable retry settlement before shutdown cancels the worker.
	execDBProbe := openInstalledSQLiteProbe(t, filepath.Join(fixture.dir, "execution", "execution.sqlite"))
	untilInstalledExecution(t, ctx, func() bool {
		if deletes.Load() == 0 {
			return false
		}
		var settled bool
		return execDBProbe.QueryRowContext(ctx, `SELECT lease_id = '' AND retry_at > 0
			FROM execution_command_stop_dispatch WHERE run_id = ?`, oldID).Scan(&settled) == nil && settled
	})
	pending, err := exec.GetRunSummary(user, &wire.GetRunSummaryRequest{Namespace: ns, RunId: oldID})
	mustWork(t, err)
	if pending.GetSummary().GetCommandStop() != "pending" {
		t.Fatalf("provider interrupt without exit evidence settled the stop: %v", pending)
	}
	if split {
		stopExec()
		stopAccess()
	} else {
		stopAll()
	}
	previous := deletes.Load()
	confirm.Store(true)
	if split {
		stopExec = fixture.start(ctx, execManifest)
	} else {
		stopAll = fixture.start(ctx, accessManifest)
	}
	exec, _ = makeExecution()
	untilInstalledExecution(t, ctx, func() bool { return deletes.Load() > previous })
	if split {
		_, err = exec.StartRun(user, manual("outage"), grpc.WaitForReady(true))
		assertInstalledRPCCode(t, err, codes.Unavailable)
		stopAccess = fixture.start(ctx, accessManifest)
	}
	untilInstalledExecution(t, ctx, func() bool {
		run, err := exec.GetRunSummary(user, &wire.GetRunSummaryRequest{Namespace: ns, RunId: oldID})
		return err == nil && run.GetSummary().GetCommandStop() == "confirmed"
	})
	list, err := exec.ListRuns(user, &wire.ListRunsRequest{Namespace: ns, TaskId: task.GetTask().GetId()})
	mustWork(t, err)
	if len(list.GetRuns()) != 1 {
		t.Fatalf("refused or replayed request created a Run: %v", list)
	}
	fresh, err := exec.StartRun(user, manual("b"))
	mustWork(t, err)
	untilInstalledExecution(t, ctx, func() bool {
		run, err := exec.GetRunSummary(user, &wire.GetRunSummaryRequest{Namespace: ns, RunId: fresh.GetRun().GetId()})
		return err == nil && run.GetSummary().GetExitCode() == 7
	})
	first, ok := commandA.Load().(installedExecutionCommand)
	if posts.Load() != 2 || !ok || first.Env["AGENT_BOARD_RUN_ID"] != oldID {
		t.Fatalf("expected one submission per Run, first for %q; got %d posts", oldID, posts.Load())
	}
	if split {
		stopExec()
		stopWork()
		stopAccess()
	} else {
		stopAll()
	}
	traces.verify(t, split, oldID, fresh.GetRun().GetId(), first.Env)
}

type installedExecutionCommand struct {
	Env map[string]string `json:"envs"`
}

func openInstalledSQLiteProbe(t *testing.T, path string) *sql.DB {
	t.Helper()
	path = filepath.ToSlash(path)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, db.Close()) })
	return db
}

func readInstalledRunBytes(t *testing.T, ctx context.Context, client wire.ExecutionServiceClient, request *wire.ReadRunRequest) []byte {
	t.Helper()
	stream, err := client.ReadRun(ctx, request)
	mustWork(t, err)
	var data bytes.Buffer
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			return data.Bytes()
		}
		mustWork(t, err)
		data.Write(chunk.Data)
	}
}

func untilInstalledExecution(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	tick := time.NewTicker(15 * time.Millisecond)
	defer tick.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatal("installed Execution condition not reached before deadline")
		case <-tick.C:
		}
	}
}
