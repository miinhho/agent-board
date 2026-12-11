package integration

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/testharness/workspacepolicy"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// TestInstalledSDKServices provisions isolated endpoints. The installed SDK
// consumer owns the operations and assertions; this test does not seed outcomes.
func TestInstalledSDKServices(t *testing.T) {
	raw, enabled := os.LookupEnv("AGENT_BOARD_SDK_CONSUMER_COMMAND")
	if !enabled {
		t.Skip("run a package's installed SDK service checks")
	}
	var command []string
	mustWork(t, json.Unmarshal([]byte(raw), &command))
	if len(command) == 0 || command[0] == "" {
		t.Fatal("AGENT_BOARD_SDK_CONSUMER_COMMAND must contain an executable and optional arguments")
	}

	const namespace = "sdk-e2e"
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	fixture := newInstalledFixture(t)
	authority, operatorToken, workloadToken := seedSDKServices(t, ctx, fixture.dir, namespace)
	public := fixture.listener("access")
	inbox := fixture.listener("inbox", "localhost")
	decision := fixture.peer("execution-decision")
	doc := installedSDKInboxDocument(authority, public, inbox)
	doc.Access["execution_decision"] = decision.listenerFields()
	fixture.start(ctx, fixture.writeJSON("services.json", doc))
	awaitSDKReceiver(t, ctx, fixture, inbox, workloadToken, authority)

	decisions, err := grpctransport.NewExecutionAdmissionClient(decision.server.GRPC, authority, fixture.peerClientTLS(decision))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, decisions.Close()) })
	cert, err := tls.LoadX509KeyPair(filepath.Join(fixture.dir, inbox.TLS.Cert), filepath.Join(fixture.dir, inbox.TLS.KeyFile))
	mustWork(t, err)
	assignmentAddress := startSDKAssignment(t, ctx, fixture.dir, cert, decisions, authority, namespace, workloadToken)
	caPath := filepath.Join(fixture.dir, installedRootFile)

	policy, err := workspacepolicy.New(filepath.Join(fixture.dir, "workspace.sqlite"))
	mustWork(t, err)
	t.Cleanup(policy.Close)
	policyServer, err := policy.Listen(ctx)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, policyServer.Close()) })
	policyCA := filepath.Join(fixture.dir, "policy-ca.pem")
	mustWork(t, os.WriteFile(policyCA, policy.RootPEM, 0o600))

	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Env = append(os.Environ(),
		"SDK_E2E_NAMESPACE="+namespace,
		"SDK_INBOX_ENDPOINT="+sdkTLSAddress(t, inbox.GRPC), "SDK_INBOX_CA="+caPath,
		"SDK_OPERATOR_TOKEN="+operatorToken, "SDK_WORKLOAD_TOKEN="+workloadToken,
		"SDK_ASSIGNMENT_ENDPOINT="+assignmentAddress, "SDK_ASSIGNMENT_CA="+caPath,
		"SDK_POLICY_ENDPOINT="+sdkTLSAddress(t, policyServer.Address), "SDK_POLICY_CA="+policyCA,
		"SDK_POLICY_NAMESPACE="+workspacepolicy.Namespace,
		"SDK_POLICY_OPERATOR_TOKEN="+policy.OperatorToken, "SDK_POLICY_GUEST_TOKEN="+policy.GuestToken,
	)
	output, err := cmd.CombinedOutput()
	redact := strings.NewReplacer(operatorToken, "[redacted]", workloadToken, "[redacted]",
		policy.OperatorToken, "[redacted]", policy.GuestToken, "[redacted]")
	if err != nil {
		t.Fatalf("installed SDK consumer: %v\n%s", err, redact.Replace(string(output)))
	}
	t.Log(redact.Replace(string(output)))
}

func seedSDKServices(t *testing.T, ctx context.Context, dir, namespace string) (authority, operatorToken, workloadToken string) {
	t.Helper()
	store, admin := openAccessFixture(t, ctx, dir)
	defer func() { mustWork(t, store.Close()) }()
	_, err := store.CreateNamespace(ctx, admin, "sdk-namespace", namespace)
	mustWork(t, err)
	operator := addInstalledPrincipal(t, ctx, store, admin, "operator", identity.User, namespace, access.Operator)
	worker := addInstalledPrincipal(t, ctx, store, admin, "worker", identity.Workload, namespace, access.Member)
	addInstalledPrincipal(t, ctx, store, admin, "owner", identity.User, namespace, access.Member)
	issue := func(principal identity.Principal) string {
		t.Helper()
		out, err := store.IssueCredential(ctx, admin, "issue-"+principal.SubjectID, principal, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: principal.SubjectID}, nil
		})
		mustWork(t, err)
		return out.Bearer
	}
	return store.AuthorityID(), issue(operator), issue(worker)
}

func installedSDKInboxDocument(authority string, public, inbox installedListener) installedDocument {
	doc := installedAccessDocument(authority, public)
	doc.Roles = append(doc.Roles, "inbox")
	doc.Listeners["inbox"] = inbox
	doc.Inbox = installedFields{"database": installedDatabase("inbox")}
	return doc
}

func awaitSDKReceiver(t *testing.T, ctx context.Context, fixture *installedFixture, listener installedListener, bearer, authority string) {
	t.Helper()
	ready, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn := dialInstalledRPC(t, listener.GRPC, fixture.clientTLS())
	_, err := accessv1.NewAccessServiceClient(conn).GetCaller(installedAdminContext(ready, bearer, authority), &accessv1.GetCallerRequest{}, grpc.WaitForReady(true))
	mustWork(t, err)
}

// The Assignment API fixture does not mount Task RPCs or start a Run scheduler.
func startSDKAssignment(t *testing.T, ctx context.Context, dir string, cert tls.Certificate, decisions *grpctransport.AccessPairClient, authority, namespace, workloadToken string) string {
	t.Helper()
	store, err := executionstorage.OpenInstalledSQLite(ctx, filepath.Join(dir, "assignments.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	admit := execution.BindWorkloadAssignment(func(workload identity.Actor) string {
		if workload.Namespace == namespace && workload.SubjectID == "worker" {
			return workloadToken
		}
		return ""
	}, func(ctx context.Context, bearer string, owner identity.Actor, workload string) error {
		return execution.AdmitWorkloadPair(ctx, decisions, authority, bearer, owner, workload)
	})
	service, err := execution.NewWorkloadAssignmentService(store, func(ctx context.Context, actor identity.Actor) (bool, error) {
		return rpcauth.IsOperator(ctx, actor), nil
	}, admit)
	mustWork(t, err)
	unary, _ := grpctransport.LiveNamespace(func(ctx context.Context, bearer, namespace string) (context.Context, error) {
		decision, err := access.ReadScope(ctx, decisions, authority, bearer, namespace)
		if err != nil {
			return nil, err
		}
		return grpctransport.WithDecision(ctx, decision), nil
	})
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12,
	})), grpc.UnaryInterceptor(unary), grpc.WaitForHandlers(true))
	grpctransport.RegisterWorkloadAssignments(server, service)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	mustWork(t, err)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		mustWork(t, <-served)
	})
	return sdkTLSAddress(t, listener.Addr().String())
}

func sdkTLSAddress(t *testing.T, address string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(address)
	mustWork(t, err)
	return net.JoinHostPort("localhost", port)
}
