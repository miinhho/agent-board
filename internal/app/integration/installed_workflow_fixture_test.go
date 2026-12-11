package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
)

func issueInstalledBearer(t *testing.T, ctx context.Context, store *access.Store, admin, label string, p identity.Principal) string {
	t.Helper()
	issued, err := store.IssueCredential(ctx, admin, "issue-"+label, p, func() (access.CredentialSpec, error) { return access.CredentialSpec{Label: label}, nil })
	mustWork(t, err)
	return issued.Bearer
}

func createInstalledNamespaces(t *testing.T, ctx context.Context, store *access.Store, admin string, names ...string) {
	t.Helper()
	for _, name := range names {
		_, err := store.CreateNamespace(ctx, admin, "namespace-"+name, name)
		mustWork(t, err)
	}
}

func (f *installedFixture) workspaceProvider(commandRoutes func(*http.ServeMux)) (*httptest.Server, installedFields) {
	f.t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "provider-key" {
			f.t.Error("wrong provider credential")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(map[string]any{"id": "sandbox", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Hour)}); err != nil {
			f.t.Error(err)
		}
	})
	mux.HandleFunc("GET /v1/sandboxes/sandbox/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]string{"endpoint": "https://" + r.Host + "/execd"}); err != nil {
			f.t.Error(err)
		}
	})
	commandRoutes(mux)
	const ca, key = "provider-ca.pem", "provider-key.json"
	provider := f.serveTrustedEndpoint(ca, mux)
	f.writeJSON(key, installedFields{"origin": provider.URL, "api_key": "provider-key"})
	return provider, installedFields{
		"database":      installedDatabase("workspace"),
		"create_limits": installedFields{"approved_images": []string{"fixture"}, "max_ttl": "4m"},
		"provider":      installedFields{"name": config.WorkspaceProviderName, "origin": provider.URL, "ca": ca, "execd_ca": ca, "api_key_file": key},
	}
}

type installedWorkflow struct {
	access, workspace, execution, inbox installedListener
	privateWorkspace                    installedPeer
	grants                              *auth.TrackedGrant
	paths                               []string
}

func (f *installedFixture) workflow(authority, namespace, worker, bearer string, workspace installedFields, split, inbox bool, amend ...func(*installedDocument)) installedWorkflow {
	f.t.Helper()
	w := installedWorkflow{access: f.listener("access"), workspace: f.listener("workspace"), execution: f.listener("execution")}
	grants := installedFields{}
	var keys [2][]byte
	for i, purpose := range []string{"run", "stop"} {
		file := purpose + "-key.json"
		keys[i] = bytes.Repeat([]byte{byte(i + 1)}, 32)
		f.writeJSON(file, installedFields{"authority_id": authority, "purpose": purpose, "key": keys[i]})
		grants[purpose+"_key_file"] = file
	}
	var err error
	w.grants, err = auth.NewTrackedGrant(authority, keys[0], keys[1])
	mustWork(f.t, err)
	purposes := []string{config.ExecutionLaunchPurpose}
	if inbox {
		purposes = append(purposes, config.ExecutionInboxPurpose)
	}
	enrollments := make([]installedFields, 0, len(purposes))
	for _, purpose := range purposes {
		scope := config.WorkloadScope{Namespace: namespace, WorkloadID: worker, Purpose: purpose}
		file := purpose + "-bearer.json"
		f.writeJSON(file, installedFields{"authority_id": authority, "scope": scope, "bearer": bearer})
		enrollments = append(enrollments, installedFields{"scope": scope, "bearer_file": file})
	}
	execution := installedFields{"database": installedDatabase("execution"), "credentials": enrollments}
	doc := installedAccessDocument(authority, w.access)
	if inbox {
		w.inbox = f.listener("inbox")
		doc.Roles = append(doc.Roles, "inbox")
		doc.Listeners["inbox"] = w.inbox
		doc.Inbox = installedFields{"database": installedDatabase("inbox")}
	}
	if !split {
		doc.Roles = append(doc.Roles, "workspace", "execution")
		doc.Listeners["workspace"], doc.Listeners["execution"] = w.workspace, w.execution
		doc.Workspace, doc.Execution, doc.TrackedGrants = workspace, execution, grants
		for _, apply := range amend {
			apply(&doc)
		}
		w.paths = []string{f.writeJSON("workflow.json", doc)}
		return w
	}
	workDecision, execDecision, privateWorkspace := f.peer("workspace-decision"), f.peer("execution-decision"), f.peer("workspace-execution")
	w.privateWorkspace = privateWorkspace
	doc.Access["workspace_decision"], doc.Access["execution_decision"] = workDecision.listenerFields(), execDecision.listenerFields()
	workDoc := newInstalledDocument(w.workspace, workDecision.accessFields(authority, "workspace"), "workspace")
	workDoc.Listeners["workspace_execution"] = privateWorkspace.listenerFields()
	workDoc.Workspace, workDoc.TrackedGrants = workspace, grants
	execDoc := newInstalledDocument(w.execution, execDecision.accessFields(authority, "execution"), "execution")
	execDoc.Execution, execDoc.TrackedGrants = execution, grants
	execution["workspace_peer"], execution["workspace_client"] = privateWorkspace.targetFields(), privateWorkspace.client
	if inbox {
		execution["inbox_peer"] = (installedPeer{server: w.inbox}).targetFields()
	}
	for _, apply := range amend {
		apply(&doc)
	}
	w.paths = []string{f.writeJSON("access.json", doc), f.writeJSON("workspace.json", workDoc), f.writeJSON("execution.json", execDoc)}
	return w
}

func (w installedWorkflow) start(f *installedFixture, ctx context.Context) func() {
	stops := make([]func(), 0, len(w.paths))
	for _, path := range w.paths {
		stops = append(stops, f.start(ctx, path))
	}
	return func() {
		for i := len(stops) - 1; i >= 0; i-- {
			stops[i]()
		}
	}
}

func configureInstalledWorkflow(t *testing.T, ctx context.Context, owner identity.Actor, worker identity.Principal, workspaceConn, executionConn *grpc.ClientConn) {
	t.Helper()
	zero := int64(0)
	policies := workspacev1.NewWorkspaceCreatePolicyServiceClient(workspaceConn)
	_, err := policies.SetCreatePolicy(ctx, &workspacev1.SetCreatePolicyRequest{Namespace: owner.Namespace, RequestId: "policy", ExpectedRevision: &zero,
		Spec: &workspacev1.CreatePolicySpec{DefaultImage: "fixture", AllowedImages: []string{"fixture"}, DefaultTtl: durationpb.New(time.Minute), MaxTtl: durationpb.New(4 * time.Minute)}}, grpc.WaitForReady(true))
	mustWork(t, err)
	assignments := executionv1.NewExecutionWorkloadAssignmentServiceClient(executionConn)
	_, err = assignments.SetWorkloadAssignment(ctx, &executionv1.SetWorkloadAssignmentRequest{Namespace: owner.Namespace, OwnerId: owner.SubjectID, WorkloadId: worker.SubjectID, RequestId: "assignment", ExpectedRevision: &zero}, grpc.WaitForReady(true))
	mustWork(t, err)
}

type installedWorkflowCommand struct {
	Argv []string          `json:"argv"`
	Env  map[string]string `json:"envs"`
}
