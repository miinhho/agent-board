package app

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/vault"
	"github.com/miinhho/agent-board/internal/workspace"
	workspaceexec "github.com/miinhho/agent-board/internal/workspace/executionrpc/workspaceexecutionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestBootstrapInstalledExecutionCredentialBinding(t *testing.T) {
	dir := t.TempDir()
	const refID = vault.EntryID("1123456789abcdef0123456789abcdef")
	const token = "test_fixture_never_show_this_bearer"
	scope := bootstrapWorkloadScope{Namespace: "red", WorkloadID: "worker-a", Purpose: executionLaunchPurpose}
	manifest := bootstrapExecutionManifest{Database: bootstrapDatabase{Driver: "sqlite", DataDir: "state"},
		Credentials: []bootstrapWorkloadCredential{{Scope: scope, Ref: vault.Ref{ID: refID, Type: vault.WorkloadBearer}}}}
	plan, err := manifest.plan(dir, true, false)
	mustWork(t, err)
	binding := vault.Binding{Roles: []string{"execution"}, ScopeID: "execution-test"}
	for _, tc := range []struct {
		name   string
		modify func(*bootstrapWorkloadBearer)
		typ    vault.EntryType
		want   bool
	}{
		{name: "enrolled", typ: vault.WorkloadBearer, want: true},
		{name: "wrong namespace", modify: func(b *bootstrapWorkloadBearer) { b.Scope.Namespace = "blue" }, typ: vault.WorkloadBearer},
		{name: "wrong workload", modify: func(b *bootstrapWorkloadBearer) { b.Scope.WorkloadID = "worker-b" }, typ: vault.WorkloadBearer},
		{name: "wrong purpose", modify: func(b *bootstrapWorkloadBearer) { b.Scope.Purpose = executionInboxPurpose }, typ: vault.WorkloadBearer},
		{name: "wrong authority", modify: func(b *bootstrapWorkloadBearer) { b.AuthorityID = "other" }, typ: vault.WorkloadBearer},
		{name: "wrong type", typ: vault.WorkspaceAPIKey}, {name: "missing entry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bearer := bootstrapWorkloadBearer{Scope: scope, AuthorityID: testAuthorityID, Bearer: token}
			if tc.modify != nil {
				tc.modify(&bearer)
			}
			entries := map[vault.EntryID]vault.Entry{}
			if tc.typ != "" {
				content, err := json.Marshal(bearer)
				mustWork(t, err)
				entries[refID] = vault.Entry{Type: tc.typ, Value: content}
			}
			snapshot, err := vault.NewSnapshot(binding, 1, entries)
			mustWork(t, err)
			ready, err := plan.preflight(snapshot, testAuthorityID, bootstrapInputs{}, nil)
			if !tc.want {
				if err == nil || ready != nil || strings.Contains(err.Error(), token) {
					t.Fatalf("configuration should fail without disclosure: %v", err)
				}
				return
			}
			mustWork(t, err)
			if got := ready.bearer(identity.Actor{Namespace: scope.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: scope.WorkloadID}}, scope.Purpose); got != token {
				t.Fatal("enrolled credential did not resolve")
			}
		})
	}
	manifest.Credentials = append(manifest.Credentials, manifest.Credentials[0])
	if _, err := manifest.plan(dir, true, false); err == nil {
		t.Fatal("duplicate scoped credential accepted")
	}
	if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
		t.Fatalf("credential preflight touched state: %v", err)
	}
}

func TestBootstrapInstalledExecutionReassignmentAndCleanup(t *testing.T) {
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
	dir := t.TempDir()
	accessDB := filepath.Join(dir, "access.sqlite")
	store, err := access.OpenSQLite(ctx, accessDB)
	mustWork(t, err)
	admin := bootstrapInboxAuthority(t, store)
	_, err = store.CreateNamespace(ctx, admin, "red", ns)
	mustWork(t, err)
	owner := addInboxAuthorityPrincipal(t, store, admin, "owner", identity.User, ns, access.Operator)
	other := addInboxAuthorityPrincipal(t, store, admin, "other", identity.User, ns, access.Member)
	a := addInboxAuthorityPrincipal(t, store, admin, "worker-a", identity.Workload, ns, access.Member)
	b := addInboxAuthorityPrincipal(t, store, admin, "worker-b", identity.Workload, ns, access.Member)
	issue := func(p identity.Principal) access.Issuance {
		out, err := store.IssueCredential(ctx, admin, "issue-"+p.SubjectID, p, func() (access.CredentialSpec, error) { return access.CredentialSpec{Label: p.SubjectID}, nil })
		mustWork(t, err)
		return out
	}
	ownerToken, otherToken, aToken, bToken := issue(owner), issue(other), issue(a), issue(b)
	authority := store.AuthorityID()
	mustWork(t, store.Close())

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
		var command workflowCommand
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
	provider := httptest.NewTLSServer(mux)
	t.Cleanup(provider.Close)
	providerRoots := x509.NewCertPool()
	providerRoots.AddCert(provider.Certificate())
	limits := workspace.CreatePolicyLimits{ApprovedImages: []string{"fixture"}, MaxTTL: time.Minute, ApprovedCommandMaxTTL: time.Minute}
	workDB := filepath.Join(dir, "workspace.sqlite")
	workSettings := &bootstrapWorkspaceReady{origin: provider.URL, apiKey: "provider-key", limits: &limits,
		tls: &tls.Config{RootCAs: providerRoots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}, execdRoots: providerRoots}
	grants, err := auth.NewTrackedGrant(authority, bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32))
	mustWork(t, err)
	execSettings := &bootstrapExecutionReady{bearers: map[bootstrapWorkloadScope]string{
		{ns, a.SubjectID, executionLaunchPurpose}: aToken.Bearer, {ns, b.SubjectID, executionLaunchPurpose}: bToken.Bearer,
	}}
	ca, key := bootstrapTestCertificate(t, 1, nil, nil, 0)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	leaf := func(serial int64, usage x509.ExtKeyUsage) tls.Certificate {
		cert, _ := bootstrapTestCertificate(t, serial, ca.Leaf, key, usage)
		return cert
	}
	server := func(cert tls.Certificate) *tls.Config {
		return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	}
	client := func(cert tls.Certificate, peer *x509.Certificate) *tls.Config {
		cfg := &tls.Config{ServerName: "127.0.0.1", RootCAs: roots, MinVersion: tls.VersionTLS12}
		if peer != nil {
			cfg.VerifyConnection = bootstrapVerifyPeerLeaf(peer)
		}
		if cert.Leaf != nil {
			cfg.Certificates = []tls.Certificate{cert}
		}
		return cfg
	}
	address := func() string {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		mustWork(t, err)
		a := l.Addr().String()
		mustWork(t, l.Close())
		return a
	}
	adminAddr, workAddr, execAddr := address(), address(), address()
	adminCert, workCert, execCert := leaf(2, x509.ExtKeyUsageServerAuth), leaf(3, x509.ExtKeyUsageServerAuth), leaf(4, x509.ExtKeyUsageServerAuth)
	accessReady := bootstrapReady{listen: adminAddr, listenerTLS: server(adminCert), access: bootstrapAccessReady{authorityID: authority, database: accessDB}}
	workReady := bootstrapReady{listen: workAddr, listenerTLS: server(workCert), workspace: workSettings, trackedGrants: grants,
		databases: map[Role]bootstrapDatabaseReady{Workspace: {sqlite: workDB}}}
	execReady := bootstrapReady{listen: execAddr, listenerTLS: server(execCert), execution: execSettings, trackedGrants: grants,
		databases: map[Role]bootstrapDatabaseReady{Execution: {sqlite: filepath.Join(dir, "execution.sqlite")}}}
	start := func(ready bootstrapReady) func() {
		life, done := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func() {
			result <- serveManifest(life, manifestLaunch{ready: ready, holdState: func(_ Role, path string) (io.Closer, error) { return os.Open(filepath.Dir(path)) }})
		}()
		stop := sync.OnceFunc(func() { done(); mustWork(t, <-result) })
		t.Cleanup(stop)
		return stop
	}
	var stopAll, stopAccess, stopExec func()
	var privateWorkAddr string
	if split {
		decision := func(serial int64) (*bootstrapDecisionReady, *tls.Config) {
			s, c := leaf(serial, x509.ExtKeyUsageServerAuth), leaf(serial+1, x509.ExtKeyUsageClientAuth)
			cfg := server(s)
			cfg.ClientCAs = roots
			return &bootstrapDecisionReady{bootstrapListenerReady: bootstrapListenerReady{address: address(), tls: cfg}, client: c.Leaf}, client(c, s.Leaf)
		}
		workDecision, workAccessTLS := decision(5)
		execDecision, execAccessTLS := decision(7)
		privateWork, execWorkTLS := decision(9)
		privateWorkAddr = privateWork.address
		accessReady.access.workspaceDecision = workDecision
		accessReady.access.executionDecision = execDecision
		workReady.access = bootstrapAccessReady{authorityID: authority, workspaceTarget: workDecision.address, clients: map[Role]*tls.Config{Workspace: workAccessTLS}}
		workReady.workspaceExecution = privateWork
		execReady.access = bootstrapAccessReady{authorityID: authority, executionTarget: execDecision.address, clients: map[Role]*tls.Config{Execution: execAccessTLS}}
		execSettings.workspaceAddress, execSettings.workspaceTLS = privateWork.address, execWorkTLS
		stopAccess = start(accessReady)
		start(workReady)
		stopExec = start(execReady)
	} else {
		accessReady.workspace, accessReady.execution, accessReady.trackedGrants = workSettings, execSettings, grants
		accessReady.databases = map[Role]bootstrapDatabaseReady{Workspace: workReady.databases[Workspace], Execution: execReady.databases[Execution]}
		accessReady.workspaceListener = bootstrapListenerReady{address: workAddr, tls: server(workCert)}
		accessReady.executionListener = bootstrapListenerReady{address: execAddr, tls: server(execCert)}
		stopAll = start(accessReady)
	}
	connection := func(addr string, cfg *tls.Config) *grpc.ClientConn {
		conn, err := dialInstalledPeer(addr, cfg)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		return conn
	}
	public := client(tls.Certificate{}, nil)
	workConn := connection(workAddr, public)
	spaces, policies := workspacev1.NewWorkspaceServiceClient(workConn), workspacev1.NewWorkspaceCreatePolicyServiceClient(workConn)
	user := outgoingCredential(ctx, ownerToken.Bearer)
	zero := int64(0)
	_, err = policies.SetCreatePolicy(user, &workspacev1.SetCreatePolicyRequest{Namespace: ns, RequestId: "policy", ExpectedRevision: &zero,
		Spec: &workspacev1.CreatePolicySpec{DefaultImage: "fixture", AllowedImages: []string{"fixture"}, DefaultTtl: durationpb.New(time.Minute), MaxTtl: durationpb.New(time.Minute)}}, grpc.WaitForReady(true))
	mustWork(t, err)
	space, err := spaces.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "workspace"})
	mustWork(t, err)
	id := space.GetWorkspace().GetId()
	makeExecution := func() (wire.ExecutionServiceClient, wire.ExecutionWorkloadAssignmentServiceClient) {
		conn := connection(execAddr, public)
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
	old, err := exec.StartRun(user, manual("a"))
	mustWork(t, err)
	oldID := old.GetRun().GetId()
	workDBProbe := selectedFixtureDB(t, workDB)
	untilInstalledExecution(t, ctx, func() bool {
		var handle string
		return workDBProbe.QueryRowContext(ctx, `SELECT handle FROM workspace_attempt_commands WHERE workspace_id = ?`, id).Scan(&handle) == nil && handle == "handle-a"
	})
	read := &wire.ReadRunRequest{Namespace: ns, RunId: oldID, Part: wire.RunPart_RUN_PART_INPUT}
	if got := readRunBytes(t, user, exec, ns, oldID, wire.RunPart_RUN_PART_INPUT); !bytes.Equal(got, []byte("a")) {
		t.Fatalf("authorized ReadRun returned %q", got)
	}
	blocked, err := exec.ReadRun(outgoingCredential(ctx, otherToken.Bearer), read)
	mustWork(t, err)
	chunk, err := blocked.Recv()
	if chunk != nil || status.Code(err) != codes.NotFound {
		t.Fatalf("other namespace member read Run bytes: %v %v", chunk, err)
	}
	if split {
		unauthenticated := workspaceexec.NewWorkspaceExecutionClient(connection(privateWorkAddr, public))
		_, err := unauthenticated.Stop(ctx, &workspacev1.StopAttemptCommandRequest{Namespace: ns, WorkspaceId: id, AttemptId: "wrong-peer"})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("private Workspace accepted missing peer: %v", err)
		}
	}
	_, err = workspaceexec.NewWorkspaceExecutionClient(workConn).Stop(ctx, &workspacev1.StopAttemptCommandRequest{})
	assertInboxCode(t, err, codes.Unimplemented)
	set(1, b.SubjectID)
	management := accessv1.NewAccessManagementServiceClient(connection(adminAddr, public))
	adminCtx := metadata.AppendToOutgoingContext(outgoingCredential(ctx, admin), accessrpc.AuthorityIDHeader, authority)
	_, err = management.RevokeCredential(adminCtx, &accessv1.RevokeCredentialRequest{RequestId: "revoke-a", Principal: &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_WORKLOAD, SubjectId: a.SubjectID}, CredentialId: aToken.Receipt.Event.Result.Credential.ID})
	mustWork(t, err)
	replay, err := exec.StartRun(user, manual("a"))
	mustWork(t, err)
	if replay.GetRun().GetId() != oldID || posts.Load() != 1 {
		t.Fatal("manual replay created or dispatched another Run")
	}
	stopped, err := exec.CancelRun(user, &wire.CancelRunRequest{Namespace: ns, RunId: oldID, SummaryOnly: true})
	mustWork(t, err)
	if stopped.GetSummary().GetCommandStop() != "pending" || deletes.Load() == 0 {
		t.Fatalf("interrupt ACK without exit evidence: %v", stopped)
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
		start(execReady)
	} else {
		start(accessReady)
	}
	exec, _ = makeExecution()
	untilInstalledExecution(t, ctx, func() bool { return deletes.Load() > previous })
	if split {
		_, err = exec.StartRun(user, manual("outage"), grpc.WaitForReady(true))
		assertInboxCode(t, err, codes.Unavailable)
		start(accessReady)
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
	first, ok := commandA.Load().(workflowCommand)
	if posts.Load() != 2 || !ok || first.Env["AGENT_BOARD_RUN_ID"] != oldID {
		t.Fatalf("expected one submission per Run, first for %q; got %d posts", oldID, posts.Load())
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
