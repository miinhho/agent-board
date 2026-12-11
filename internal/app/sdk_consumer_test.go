package app

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/testharness/testtls"
	"github.com/miinhho/agent-board/internal/testharness/workspacepolicy"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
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
	dir := t.TempDir()
	// Use a certificate type supported by all SDK gRPC runtimes.
	serverCert, caPEM, err := testtls.Loopback("SDK services")
	mustWork(t, err)
	certPath, keyPath := filepath.Join(dir, "sdk-leaf.pem"), filepath.Join(dir, "sdk-key.pem")
	caPath := filepath.Join(dir, "sdk-ca.pem")
	keyDER, err := x509.MarshalPKCS8PrivateKey(serverCert.PrivateKey)
	mustWork(t, err)
	mustWork(t, os.WriteFile(certPath, []byte(bootstrapTestCertificatePEM(serverCert)), 0o600))
	mustWork(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
	mustWork(t, os.WriteFile(caPath, caPEM, 0o600))
	operator := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	worker := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	operatorToken, workloadToken := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	inbox := startRole(t, Inbox, fixtureAdmission(serviceSettings{
		DataDir: filepath.Join(dir, "inbox"), Inbox: &inboxSettings{}, TLS: tlsFiles{Cert: certPath, Key: keyPath},
	}, []fixtureCredential{{Token: operatorToken, Principal: operator}, {Token: workloadToken, Principal: worker}}, operator))

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	assignmentAddress := startSDKAssignment(t, ctx, dir, serverCert, operator, worker, operatorToken)

	policy, err := workspacepolicy.New(filepath.Join(dir, "workspace.sqlite"))
	mustWork(t, err)
	t.Cleanup(policy.Close)
	policyServer, err := policy.Listen(ctx)
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, policyServer.Close()) })
	_, port, err := net.SplitHostPort(policyServer.Address)
	mustWork(t, err)
	policyCA := filepath.Join(dir, "policy-ca.pem")
	mustWork(t, os.WriteFile(policyCA, policy.RootPEM, 0o600))

	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Env = append(os.Environ(),
		"SDK_E2E_NAMESPACE="+namespace,
		"SDK_INBOX_ENDPOINT="+sdkTLSAddress(inbox.listener.Addr()), "SDK_INBOX_CA="+caPath,
		"SDK_OPERATOR_TOKEN="+operatorToken, "SDK_WORKLOAD_TOKEN="+workloadToken,
		"SDK_ASSIGNMENT_ENDPOINT="+assignmentAddress, "SDK_ASSIGNMENT_CA="+caPath,
		"SDK_POLICY_ENDPOINT="+net.JoinHostPort("localhost", port), "SDK_POLICY_CA="+policyCA,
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

// Use the real managed Assignment service without enabling that receiver in
// the default production Execution role or starting an unused Run scheduler.
func startSDKAssignment(t *testing.T, ctx context.Context, dir string, cert tls.Certificate, operator, worker identity.Actor, token string) string {
	t.Helper()
	store, err := executionstorage.OpenInstalledSQLite(ctx, filepath.Join(dir, "assignments.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	policy, err := identity.NewNamespaces(map[string]identity.Membership{
		operator.Namespace: {Members: []identity.Principal{operator.Principal, worker.Principal}, Operators: []identity.Principal{operator.Principal}},
	})
	mustWork(t, err)
	service, err := execution.NewWorkloadAssignmentService(store, func(_ context.Context, actor identity.Actor) (bool, error) {
		return policy.IsOperator(actor), nil
	}, func(_ context.Context, namespace, ownerID, workloadID string) error {
		if namespace != operator.Namespace || ownerID != "owner" || workloadID != worker.SubjectID {
			return execution.ErrAssignmentUnavailable
		}
		return nil
	})
	mustWork(t, err)
	creds, err := auth.NewCredentials([]auth.Credential{{Token: token, Principal: operator.Principal}})
	mustWork(t, err)
	server := configuredGRPC(&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, creds, policy)
	grpctransport.RegisterWorkloadAssignments(server, service)
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	mustWork(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return sdkTLSAddress(listener.Addr())
}

func sdkTLSAddress(addr net.Addr) string {
	return net.JoinHostPort("localhost", strconv.Itoa(addr.(*net.TCPAddr).Port))
}
