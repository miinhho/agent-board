package app

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func TestSplitExecutionTLS(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("run on Linux with isolated Go system roots")
	}
	const childEnv = "AGENT_BOARD_TEST_SPLIT_TLS_ROOTS"
	if dir := os.Getenv(childEnv); dir != "" {
		checkSplitExecutionTLS(t, dir)
		return
	}

	// Go caches system roots for the lifetime of the process. Only the child
	// sees the private CA, and neither process changes the OS trust store.
	dir := t.TempDir()
	writeSplitTLSChain(t, dir, "trusted")
	writeSplitTLSChain(t, dir, "untrusted")
	binary, err := os.Executable()
	mustWork(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, binary, "-test.run=^TestSplitExecutionTLS$", "-test.v", "-test.timeout=50s")
	child.Env = append(child.Environ(),
		childEnv+"="+dir, "SSL_CERT_FILE="+filepath.Join(dir, "trusted-ca.pem"), "SSL_CERT_DIR="+t.TempDir(),
		"NO_PROXY=*", "no_proxy=*", "OTEL_EXPORTER_OTLP_ENDPOINT=", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=", "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=",
	)
	output, err := child.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated TLS test failed: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}

func checkSplitExecutionTLS(t *testing.T, dir string) {
	t.Helper()
	// Fixture clients may reach either CA to create resources directly. Only
	// Execution's production dialer is restricted to the trusted CA.
	fixtureRoots := x509.NewCertPool()
	for _, ca := range []string{"trusted", "untrusted"} {
		data, err := os.ReadFile(filepath.Join(dir, ca+"-ca.pem"))
		mustWork(t, err)
		if !fixtureRoots.AppendCertsFromPEM(data) {
			t.Fatalf("could not load fixture CA %s", ca)
		}
	}
	t.Run("trusted", func(t *testing.T) {
		checkSplitTLSFlow(t, dir, fixtureRoots, "", "", "")
	})
	t.Run("approved-command", func(t *testing.T) {
		checkWorkspaceApprovedCommand(t, dir)
	})
	for _, peer := range []Role{Inbox, Workspace} {
		for _, fault := range []struct{ name, diagnostic string }{
			{"plaintext", "first record does not look like a TLS handshake"},
			{"wrong-hostname", "certificate is valid for 127.0.0.2, not 127.0.0.1"},
			{"untrusted", "certificate signed by unknown authority"},
		} {
			t.Run(string(peer)+"/"+fault.name, func(t *testing.T) {
				checkSplitTLSFlow(t, dir, fixtureRoots, peer, fault.name, fault.diagnostic)
			})
		}
	}
}

func checkSplitTLSFlow(t *testing.T, dir string, fixtureRoots *x509.CertPool, failedPeer Role, fault, diagnostic string) {
	t.Helper()
	commands := make(chan workflowCommand, 4)
	provider := splitTLSProvider(t, commands)
	t.Cleanup(provider.Close)

	owner := identity.Actor{Namespace: "split-tls", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	ownerToken, workerToken := rand.Text()+rand.Text(), rand.Text()+rand.Text()
	settings := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), Inbox: &inboxSettings{},
		Workspace:           &workspaceSettings{URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
		Execution:           &executionSettings{},
		WorkspaceDelegation: rand.Text() + rand.Text(),
	}, []fixtureCredential{{Token: ownerToken, Principal: owner}, {Token: workerToken, Principal: worker}})
	fixtureExecutionWorkload(&settings, owner, workload{SubjectID: worker.SubjectID, Token: workerToken})
	startPeer := func(role Role) (string, *grpc.ClientConn) {
		cfg := settings
		peerFault := ""
		if role == failedPeer {
			peerFault = fault
		}
		leafName := "trusted"
		serverName := ""
		switch peerFault {
		case "untrusted":
			leafName = "untrusted"
		case "wrong-hostname":
			leafName = "wrong-hostname"
			serverName = "127.0.0.2" // Only the fixture client uses the presented identity.
		}
		if peerFault != "plaintext" {
			cfg.TLS = tlsFiles{Cert: filepath.Join(dir, leafName+"-leaf.pem"), Key: filepath.Join(dir, leafName+"-key.pem")}
		}
		server := startRole(t, role, cfg)
		address := server.listener.Addr().String()
		if peerFault == "plaintext" {
			return "tls://" + address, testConnection(t, server)
		}
		transport := credentials.NewTLS(&tls.Config{RootCAs: fixtureRoots, ServerName: serverName, MinVersion: tls.VersionTLS12})
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(transport))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		return "tls://" + address, conn
	}
	inboxAddress, inboxConn := startPeer(Inbox)
	workspaceAddress, workspaceConn := startPeer(Workspace)
	settings.Execution.InboxAddress, settings.Execution.WorkspaceAddress = inboxAddress, workspaceAddress

	link, method := Workspace, workspacev1.WorkspaceService_RunCommand_FullMethodName
	if failedPeer == Inbox {
		link, method = Inbox, inboxv1.InboxService_Claim_FullMethodName
	}
	rpcStatus := watchSplitTLSCall(t, method)
	execution := executionv1.NewExecutionServiceClient(testConnection(t, startRole(t, Execution, settings)))
	inbox, space := inboxv1.NewInboxServiceClient(inboxConn), workspacev1.NewWorkspaceServiceClient(workspaceConn)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ownerCtx, workerCtx := rpcauth.Outgoing(ctx, ownerToken), rpcauth.Outgoing(ctx, workerToken)
	const topic, messageID, payload = "tls-signal", "tls-message", `{"approved":true}`
	_, err := inbox.Subscribe(workerCtx, &inboxv1.SubscribeRequest{Namespace: owner.Namespace, Topic: topic, SubscriptionId: topic})
	mustWork(t, err)
	created, err := space.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: owner.Namespace, OperationId: "tls-workspace"})
	mustWork(t, err)
	_, err = inbox.Publish(ownerCtx, &inboxv1.PublishRequest{Namespace: owner.Namespace, Topic: topic, MessageId: messageID, Payload: []byte(`{"payload":` + payload + `}`)})
	mustWork(t, err)
	argv := []string{"tls-program", "literal arg"}
	task, err := execution.CreateTask(ownerCtx, &executionv1.CreateTaskRequest{Namespace: owner.Namespace, OperationId: "tls-task", Spec: &executionv1.TaskSpec{
		WorkspaceId: created.GetWorkspace().GetId(), Argv: argv, MaxFailures: 1,
		Schedule:             &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_EVENT},
		SignalSubscriptionId: topic, SignalPublisher: &executionv1.Publisher{SubjectId: owner.SubjectID, Kind: string(owner.Kind)},
	}})
	mustWork(t, err)
	request := &executionv1.ListRunsRequest{Namespace: owner.Namespace, TaskId: task.GetTask().GetId()}

	select {
	case got := <-rpcStatus:
		if diagnostic == "" && got != "" {
			t.Fatalf("Execution's trusted %s RPC failed: %s", link, got)
		}
		if diagnostic != "" && (!strings.Contains(got, "authentication handshake failed") || !strings.Contains(got, diagnostic)) {
			t.Fatalf("Execution's %s RPC error = %q, want TLS handshake error containing %q", link, got, diagnostic)
		}
	case <-ctx.Done():
		t.Fatalf("Execution did not finish the %s RPC: %v", link, ctx.Err())
	}
	if failedPeer == Inbox {
		claim, err := inbox.Claim(workerCtx, &inboxv1.ClaimRequest{Namespace: owner.Namespace, SubscriptionId: topic})
		mustWork(t, err)
		if claim.GetDelivery().GetMessageId() != messageID {
			t.Fatalf("signal not available after Execution's rejected claim: %v", claim)
		}
		runs, err := execution.ListRuns(ownerCtx, request)
		mustWork(t, err)
		if len(runs.GetRuns()) != 0 {
			t.Fatalf("rejected Inbox link started a Run: %v", runs)
		}
		return
	}

	awaitSignalAck(t, ctx, settings.database("inbox"), owner.Namespace, topic, messageID)
	wantState := "succeeded"
	if failedPeer == Workspace {
		wantState = "failed"
	}
	var run *executionv1.Run
	timer := time.NewTicker(10 * time.Millisecond)
	defer timer.Stop()
	for {
		runs, err := execution.ListRuns(ownerCtx, request)
		mustWork(t, err)
		if len(runs.GetRuns()) > 1 {
			t.Fatalf("one publication created multiple Runs: %v", runs)
		}
		if len(runs.GetRuns()) == 1 {
			run = runs.GetRuns()[0]
			if run.GetFinishedAt() != nil {
				break
			}
		}
		select {
		case <-timer.C:
		case <-ctx.Done():
			t.Fatalf("signal did not produce a finished Run: %v; last Run: %v", ctx.Err(), run)
		}
	}
	if run.GetState() != wantState || string(run.GetInput()) != payload {
		t.Fatalf("unexpected Run state or signal input: %v; want %s with %s", run, wantState, payload)
	}
	attempts, err := execution.ListAttempts(ownerCtx, &executionv1.ListAttemptsRequest{Namespace: owner.Namespace, RunId: run.GetId()})
	mustWork(t, err)
	if len(attempts.GetAttempts()) != 1 || attempts.GetAttempts()[0].GetState() != wantState {
		t.Fatalf("want exactly one %s Workspace attempt: %v", wantState, attempts)
	}
	if failedPeer == Workspace {
		select {
		case command := <-commands:
			t.Fatalf("rejected Workspace link reached the provider: %+v", command)
		default:
		}
		return
	}
	command := awaitCommand(t, ctx, commands)
	if command.Env["AGENT_BOARD_RUN_ID"] != run.GetId() || command.Env["AGENT_BOARD_ATTEMPT_ID"] != attempts.GetAttempts()[0].GetId() ||
		!slices.Equal(command.Argv, argv) || run.ExitCode == nil || run.GetExitCode() != 0 {
		t.Fatalf("Workspace command %+v did not match the successful Run and attempt: %v; %v", command, run, attempts)
	}
}

func watchSplitTLSCall(t *testing.T, method string) <-chan string {
	t.Helper()
	observed := make(chan string, 1)
	endpoint := traceTestSink(t, func(request *tracepb.ExportTraceServiceRequest) {
		for _, resource := range request.GetResourceSpans() {
			for _, scope := range resource.GetScopeSpans() {
				for _, span := range scope.GetSpans() {
					if span.GetKind() == tracev1.Span_SPAN_KIND_CLIENT && span.GetName() == strings.TrimPrefix(method, "/") {
						select {
						case observed <- span.GetStatus().GetMessage():
						default:
						}
					}
				}
			}
		}
	})
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION", "none")
	t.Setenv("OTEL_TRACES_SAMPLER", "always_on")
	t.Setenv("OTEL_BSP_SCHEDULE_DELAY", "25")
	return observed
}

func splitTLSProvider(t *testing.T, commands chan<- workflowCommand) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		mustReply := map[string]any{"id": "sandbox", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Hour)}
		if err := json.NewEncoder(w).Encode(mustReply); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /v1/sandboxes/sandbox/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]string{"endpoint": "http://" + r.Host + "/execd"}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		var command workflowCommand
		if err := json.NewDecoder(r.Body).Decode(&command); err != nil {
			http.Error(w, "invalid command", http.StatusBadRequest)
			return
		}
		select {
		case commands <- command:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if _, err := io.WriteString(w, "data: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n"); err != nil {
			t.Error(err)
		}
	})
	return httptest.NewServer(mux)
}

func writeSplitTLSChain(t *testing.T, dir, name string) {
	t.Helper()
	ca, caKey := writeTestTLSIssuer(t, dir, name)
	writeSplitTLSLeaf(t, dir, name, "127.0.0.1", ca, caKey)
	if name == "trusted" {
		writeSplitTLSLeaf(t, dir, "wrong-hostname", "127.0.0.2", ca, caKey)
	}
}

func writeTestTLSIssuer(t *testing.T, dir, name string) (*x509.Certificate, ed25519.PrivateKey) {
	t.Helper()
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	mustWork(t, err)
	now := time.Now()
	ca := x509.Certificate{
		Subject: pkix.Name{CommonName: name + " split TLS test CA"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, &ca, &ca, caPub, caKey)
	mustWork(t, err)
	mustWork(t, os.WriteFile(filepath.Join(dir, name+"-ca.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600))
	return &ca, caKey
}

func writeSplitTLSLeaf(t *testing.T, dir, name, host string, ca *x509.Certificate, caKey ed25519.PrivateKey) {
	t.Helper()
	leafPub, leafKey, err := ed25519.GenerateKey(rand.Reader)
	mustWork(t, err)
	leaf := x509.Certificate{
		NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		leaf.IPAddresses = []net.IP{ip}
	} else {
		leaf.DNSNames = []string{host}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, &leaf, ca, leafPub, caKey)
	mustWork(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	mustWork(t, err)
	mustWork(t, os.WriteFile(filepath.Join(dir, name+"-leaf.pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600))
	mustWork(t, os.WriteFile(filepath.Join(dir, name+"-key.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600))
}
