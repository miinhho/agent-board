package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/apptest"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/gateway"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const recoveryImage = "test:image"
const recoveryWorkspaceTTL = 5 * time.Minute

type databaseWorkflow struct {
	inboxDB, executionDB, workspaceDB pollFixtureDatabase
	lease                             time.Duration
	authority                         *access.Store
	owner                             identity.Actor
	worker                            identity.Principal
	ownerToken, workerToken           string
	grants                            *auth.TrackedGrant
	serverTLS, clientTLS              *tls.Config
}

func newDatabaseWorkflow(t *testing.T, driver string, lease time.Duration, otherNamespaces ...string) *databaseWorkflow {
	t.Helper()
	f := &databaseWorkflow{
		inboxDB:     pollFixtureDatabase{driver, dbtest.DSN(t, driver)},
		executionDB: pollFixtureDatabase{driver, dbtest.DSN(t, driver)},
		workspaceDB: pollFixtureDatabase{driver, dbtest.DSN(t, driver)},
		lease:       lease,
	}
	ctx := t.Context()
	var err error
	f.authority, err = accessstorage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, f.authority.Close()) })
	admin := apptest.BootstrapAuthority(t, f.authority)
	const namespace = "red"
	_, err = f.authority.CreateNamespace(ctx, admin, "create-"+namespace, namespace)
	mustWork(t, err)
	f.owner = identity.Actor{Namespace: namespace, Principal: apptest.AddPrincipal(t, f.authority, admin, "owner", identity.User, namespace, access.Operator)}
	f.worker = apptest.AddPrincipal(t, f.authority, admin, "consumer", identity.Workload, namespace, access.Member)
	for _, ns := range otherNamespaces {
		_, err := f.authority.CreateNamespace(ctx, admin, "create-"+ns, ns)
		mustWork(t, err)
		_, err = f.authority.SetAssignment(ctx, admin, "owner-"+ns, f.owner.Principal, ns, access.Operator)
		mustWork(t, err)
		_, err = f.authority.SetAssignment(ctx, admin, "consumer-"+ns, f.worker, ns, access.Member)
		mustWork(t, err)
	}
	issue := func(p identity.Principal) string {
		credential, err := f.authority.IssueCredential(ctx, admin, "token-"+p.SubjectID, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: p.SubjectID}, nil
		})
		mustWork(t, err)
		return credential.Bearer
	}
	f.ownerToken, f.workerToken = issue(f.owner.Principal), issue(f.worker)
	f.grants, err = auth.NewTrackedGrant(f.authority.AuthorityID(), bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32))
	mustWork(t, err)
	ca, key := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	leaf, _ := configtest.BootstrapTestCertificate(t, 2, ca.Leaf, key, x509.ExtKeyUsageServerAuth)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	f.serverTLS = &tls.Config{Certificates: []tls.Certificate{leaf}, MinVersion: tls.VersionTLS12}
	f.clientTLS = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	return f
}

func (f *databaseWorkflow) operator(ctx context.Context, actor identity.Actor) (bool, error) {
	scope, err := access.ReadScope(ctx, f.authority, f.authority.AuthorityID(), f.ownerToken, actor.Namespace)
	return scope.Principal == actor.Principal && scope.Role == access.Operator, err
}

func (f *databaseWorkflow) dial(t *testing.T, address string, opts ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	opts = append(opts, grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(credentials.NewTLS(f.clientTLS)))
	conn, err := grpc.NewClient(address, opts...)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	return conn
}

func (f *databaseWorkflow) start(t *testing.T, provider workspace.Provider, loseNamespace string, beforeAck func(context.Context, *inboxv1.Lease)) databaseClients {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pin := f.authority.AuthorityID()
	inboxStore, err := inboxstorage.OpenServerStore(ctx, f.inboxDB.driver, f.inboxDB.dsn)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, inboxStore.Close()) })
	inboxServer, _, err := grpctransport.NewInboxServer(f.serverTLS, inboxStore, f.lease, pin, f.authority)
	mustWork(t, err)
	inboxAddress, _ := apptest.ServeRPC(t, inboxServer)
	manual := inboxv1.NewInboxServiceClient(f.dial(t, inboxAddress))
	gate := &databaseAckGate{loseNamespace: loseNamespace, beforeAck: beforeAck, acks: make(chan *inboxv1.Lease, 1)}
	peer := inboxv1.NewInboxServiceClient(f.dial(t, inboxAddress, grpc.WithUnaryInterceptor(gate.invoke)))

	workspaceStore, err := workspacestorage.OpenServerStoreWithCreatePolicy(ctx, f.workspaceDB.driver, f.workspaceDB.dsn)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, workspaceStore.Close()) })
	mustWork(t, workspaceStore.SetProvider(ctx, config.WorkspaceProviderName))
	workspaces, err := workspace.NewPolicyService(workspaceStore, provider, workspace.CreatePolicyLimits{
		ApprovedImages: []string{recoveryImage}, MaxTTL: recoveryWorkspaceTTL, ApprovedCommandMaxTTL: recoveryWorkspaceTTL,
	}, f.operator)
	mustWork(t, err)
	t.Cleanup(workspaces.StopObservers)
	workspaceServer, err := grpctransport.NewManagedWorkspaceReceiver(f.serverTLS, workspaces, pin, f.authority)
	mustWork(t, err)
	workspaceAddress, _ := apptest.ServeRPC(t, workspaceServer)

	bearer := func(actor identity.Actor) string {
		if actor.Principal == f.worker {
			return f.workerToken
		}
		return ""
	}
	admit := func(ctx context.Context, token string, owner identity.Actor, workload string) error {
		return execution.AdmitWorkloadPair(ctx, f.authority, pin, token, owner, workload)
	}
	runner := execution.WorkspaceRunner{Workspace: workspace.NewTrackedCommands(workspaces, f.grants, pin, f.authority), Grants: f.grants, Admit: admit, Bearer: bearer}
	executionStore, err := executionstorage.OpenInstalledServer(ctx, f.executionDB)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, executionStore.Close()) })
	service, assignments, err := execution.NewManagedWorkloadAssignmentServices(executionStore, execution.Config{
		Runner: runner, DecodeSignal: execution.DecodeInboxSignal,
		ManagedInboxFor: execution.BindManagedInbox(func(actor identity.Actor, token string) execution.Inbox {
			return grpctransport.NewInboxClient(peer, actor, token)
		}, func(_ context.Context, actor identity.Actor) (string, error) { return bearer(actor), nil }, admit),
	}, f.operator, execution.BindWorkloadAssignment(bearer, admit))
	mustWork(t, err)
	mustWork(t, service.Start(ctx))
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		mustWork(t, service.Stop(stop))
	})
	executionAddress, _ := apptest.ServeRPC(t, grpctransport.NewManagedExecutionReceiver(f.serverTLS, service, assignments, pin, f.authority))
	return databaseClients{
		inbox: manual, execution: executionv1.NewExecutionServiceClient(f.dial(t, executionAddress)),
		workspace: workspacev1.NewWorkspaceServiceClient(f.dial(t, workspaceAddress)),
		acks:      gate.acks, workspaces: workspaces, assignments: assignments,
	}
}

func (f *databaseWorkflow) prepareNamespace(t *testing.T, ctx context.Context, c databaseClients, namespace string) {
	t.Helper()
	owner := identity.Actor{Namespace: namespace, Principal: f.owner.Principal}
	zeroPolicy := int64(0)
	_, err := c.workspaces.SetCreatePolicy(ctx, owner, workspace.SetCreatePolicyRequest{RequestID: "create-policy", ExpectedRevision: &zeroPolicy,
		Policy: workspace.Config{DefaultImage: recoveryImage, AllowedImages: []string{recoveryImage}, DefaultTTL: recoveryWorkspaceTTL, MaxTTL: recoveryWorkspaceTTL},
	})
	mustWork(t, err)
	var zeroAssignment execution.AssignmentRevision
	_, err = c.assignments.SetWorkloadAssignment(ctx, owner, execution.SetWorkloadAssignmentRequest{RequestID: "assignment",
		OwnerID: owner.SubjectID, WorkloadID: f.worker.SubjectID, ExpectedRevision: &zeroAssignment,
	})
	mustWork(t, err)
}

func (f *databaseWorkflow) openGateway(t *testing.T, ctx context.Context, database pollFixtureDatabase) *gateway.Service {
	t.Helper()
	store, err := gatewaystorage.OpenServerStore(ctx, database.driver, database.dsn)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	return gateway.NewDirectService(store, func(ctx context.Context, actor identity.Actor) bool {
		ok, err := f.operator(ctx, actor)
		return err == nil && ok
	})
}

type databaseProviderCommand struct {
	Argv       []string          `json:"argv"`
	Env        map[string]string `json:"envs"`
	Timeout    int64             `json:"timeout"`
	providerID string
}

func serveDatabaseWorkflowProvider(t *testing.T, commands chan<- databaseProviderCommand, allowExit <-chan struct{}) (workspace.Provider, string) {
	t.Helper()
	var sandboxes, executions atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(map[string]any{
			"id": strconv.FormatInt(sandboxes.Add(1), 10), "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Hour),
		}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /v1/sandboxes/{sandbox}/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]string{"endpoint": "https://" + r.Host + "/execd/" + r.PathValue("sandbox")}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("POST /execd/{sandbox}/command", func(w http.ResponseWriter, r *http.Request) {
		var cmd databaseProviderCommand
		if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
			t.Errorf("decode provider command: %v", err)
			http.Error(w, "invalid command", http.StatusBadRequest)
			return
		}
		cmd.providerID = r.PathValue("sandbox")
		if allowExit != nil && (cmd.Timeout <= 0 || cmd.Timeout > (2*time.Minute).Milliseconds()) {
			t.Errorf("provider command not bounded by the Attempt lifetime: %d ms", cmd.Timeout)
		}
		select {
		case commands <- cmd:
		case <-r.Context().Done():
			return
		}
		if allowExit != nil {
			select {
			case <-allowExit:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		handle := strconv.FormatInt(executions.Add(1), 10)
		if _, err := fmt.Fprintf(w, "data: {\"type\":\"init\",\"text\":%q}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n", handle); err != nil && r.Context().Err() == nil {
			t.Error(err)
		}
	})
	server := httptest.NewTLSServer(mux)
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	provider, err := opensandbox.New(opensandbox.Config{URL: server.URL, APIKey: "fixture", TLS: &opensandbox.TLSConfig{
		LifecycleRootCAs: roots, LifecycleServerName: "127.0.0.1", ExecdRootCAs: roots,
	}})
	mustWork(t, err)
	return provider, server.URL
}

func awaitDatabaseProviderCommand(t *testing.T, ctx context.Context, commands <-chan databaseProviderCommand) databaseProviderCommand {
	t.Helper()
	select {
	case cmd := <-commands:
		return cmd
	case <-ctx.Done():
		t.Fatal("provider did not receive a Workspace command")
		return databaseProviderCommand{}
	}
}
