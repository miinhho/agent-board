package integration

import (
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/configtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestLiveOpenSandboxLifecycle(t *testing.T) {
	image := os.Getenv("AGENT_BOARD_TEST_OPENSANDBOX_IMAGE")
	if image == "" {
		t.Skip("set AGENT_BOARD_TEST_OPENSANDBOX_IMAGE to opt into the live lifecycle probe")
	}
	const ttl = 3 * time.Minute
	fixture := newLiveSandboxDeployment(t, image, ttl, "sandbox-test", "", "", false, false)
	fixture.serve(t)
	client := fixture.workspace(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ownerCtx := fixture.auth(ctx, fixture.ownerToken)
	fixture.setCreatePolicy(t, ownerCtx, image, ttl)
	created, err := client.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: fixture.namespace, OperationId: rand.Text()})
	mustWork(t, err)
	id := created.GetWorkspace().GetId()
	if id == "" {
		t.Fatal("CreateWorkspace did not return an ID")
	}
	deleteRequest := &workspacev1.DeleteWorkspaceRequest{Namespace: fixture.namespace, WorkspaceId: id}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := client.DeleteWorkspace(fixture.auth(ctx, fixture.ownerToken), deleteRequest); err != nil {
			t.Error(err)
		}
	})

	get := &workspacev1.GetWorkspaceRequest{Namespace: fixture.namespace, WorkspaceId: id}
	awaitLiveSandbox(t, ctx, "Workspace to be running", func() bool {
		current, err := client.GetWorkspace(ownerCtx, get)
		mustWork(t, err)
		return current.GetWorkspace().GetState() == "Running"
	})
	command := &workspacev1.RunCommandRequest{Namespace: fixture.namespace, WorkspaceId: id, Argv: []string{"/bin/sh", "-c", "exit 23"}}
	if _, err := client.RunCommand(fixture.auth(ctx, fixture.otherToken), command); status.Code(err) != codes.NotFound {
		t.Fatalf("non-owner command returned %v, want NotFound", err)
	}
	result, err := client.RunCommand(ownerCtx, command)
	mustWork(t, err)
	if result.GetExitCode() != 23 {
		t.Fatalf("sandbox exit code = %d, want 23", result.GetExitCode())
	}

	provider := fixture.provider
	underlying, err := provider.Find(ctx, id)
	mustWork(t, err)
	_, err = client.DeleteWorkspace(ownerCtx, deleteRequest)
	mustWork(t, err)
	awaitLiveSandbox(t, ctx, "OpenSandbox resource to disappear", func() bool {
		_, err := provider.Get(ctx, underlying.ID)
		if errors.Is(err, workspace.ErrNotFound) {
			return true
		}
		mustWork(t, err)
		return false
	})
}

func awaitLiveSandbox(t *testing.T, ctx context.Context, subject string, check func() bool) {
	t.Helper()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", subject, ctx.Err())
		case <-ticker.C:
		}
	}
}

type liveListener struct {
	GRPC string      `json:"grpc"`
	TLS  liveKeyPair `json:"tls"`
}

type liveKeyPair struct {
	Cert string `json:"cert"`
	Key  string `json:"key_file"`
}

type liveSandboxDeployment struct {
	main, execution, authority, namespace string
	ownerToken, otherToken, workerToken   string
	workspaceAddress, inboxAddress        string
	executionAddress                      string
	trust, controlTrust                   credentials.TransportCredentials
	provider                              *opensandbox.Provider
}

func newLiveSandboxDeployment(t *testing.T, image string, ttl time.Duration, namespace, otherNamespace, controlHost string, withExecution, split bool) liveSandboxDeployment {
	t.Helper()
	dir := t.TempDir()
	ctx := t.Context()
	required := func(name string) string {
		t.Helper()
		value := os.Getenv(name)
		if value == "" {
			t.Fatalf("live OpenSandbox test requires %s", name)
		}
		return value
	}
	origin, apiKey := required("AGENT_BOARD_TEST_OPENSANDBOX_URL"), required("AGENT_BOARD_TEST_OPENSANDBOX_KEY")
	providerCA, execdCA := required("AGENT_BOARD_TEST_OPENSANDBOX_CA"), required("AGENT_BOARD_TEST_OPENSANDBOX_EXECD_CA")
	parsed, err := url.Parse(origin)
	mustWork(t, err)
	roots := func(path string) *x509.CertPool {
		t.Helper()
		pem, err := os.ReadFile(path)
		mustWork(t, err)
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			t.Fatalf("invalid test CA: %s", path)
		}
		return pool
	}
	provider, err := opensandbox.New(opensandbox.Config{URL: origin, APIKey: apiKey, TLS: &opensandbox.TLSConfig{
		LifecycleServerName: parsed.Hostname(), LifecycleRootCAs: roots(providerCA), ExecdRootCAs: roots(execdCA),
	}})
	mustWork(t, err)
	d := liveSandboxDeployment{namespace: namespace, provider: provider}
	store, admin := openAccessFixture(t, ctx, dir)
	defer func() { mustWork(t, store.Close()) }()
	d.authority = store.AuthorityID()
	_, err = store.CreateNamespace(ctx, admin, namespace, namespace)
	mustWork(t, err)
	assign := func(p identity.Principal, ns string, role access.Role) {
		t.Helper()
		_, err := store.SetAssignment(ctx, admin, "assign-"+p.SubjectID+"-"+ns, p, ns, role)
		mustWork(t, err)
	}
	issue := func(p identity.Principal, role access.Role) string {
		t.Helper()
		_, err := store.CreatePrincipal(ctx, admin, "principal-"+p.SubjectID, p)
		mustWork(t, err)
		assign(p, namespace, role)
		cred, err := store.IssueCredential(ctx, admin, "issue-"+p.SubjectID, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: p.SubjectID, ExpiresAt: time.Now().Add(5 * time.Minute)}, nil
		})
		mustWork(t, err)
		return cred.Bearer
	}
	owner := identity.Principal{Kind: identity.User, SubjectID: "owner"}
	d.ownerToken = issue(owner, access.Operator)
	if otherNamespace != "" {
		_, err = store.CreateNamespace(ctx, admin, otherNamespace, otherNamespace)
		mustWork(t, err)
		assign(owner, otherNamespace, access.Operator)
	}
	if withExecution {
		d.workerToken = issue(identity.Principal{Kind: identity.Workload, SubjectID: "worker"}, access.Member)
	} else {
		d.otherToken = issue(identity.Principal{Kind: identity.User, SubjectID: "other"}, access.Operator)
	}

	files := make(map[string][]byte)
	jsonFile := func(name string, data any) string {
		t.Helper()
		files[name], err = json.Marshal(data)
		mustWork(t, err)
		return name
	}
	ca, signer := configtest.BootstrapTestCertificate(t, 1, nil, nil, 0)
	const caFile = "peers-ca.pem"
	files[caFile] = []byte(configtest.BootstrapTestCertificatePEM(ca))
	serial := int64(1)
	cert := func(name string, usage x509.ExtKeyUsage) liveKeyPair {
		serial++
		leaf, key := configtest.BootstrapTestCertificate(t, serial, ca.Leaf, signer, usage)
		pair := liveKeyPair{Cert: name + ".pem", Key: name + "-key.pem"}
		files[pair.Cert] = []byte(configtest.BootstrapTestCertificatePEM(leaf))
		files[pair.Key] = configtest.BootstrapTestKey(t, key)
		return pair
	}
	var sockets []net.Listener
	defer func() {
		for _, socket := range sockets {
			mustWork(t, socket.Close())
		}
	}()
	listen := func(host string) string {
		t.Helper()
		socket, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
		mustWork(t, err)
		sockets = append(sockets, socket)
		return socket.Addr().String()
	}
	listener := func(name string) liveListener {
		return liveListener{listen("127.0.0.1"), cert(name, x509.ExtKeyUsageServerAuth)}
	}
	db := func(role string) map[string]string { return map[string]string{"driver": "sqlite", "data_dir": role} }
	root, work := listener("access"), listener("workspace")
	d.workspaceAddress = work.GRPC
	listeners := map[string]any{"grpc": root.GRPC, "tls": root.TLS, "workspace": work}
	accessSection := map[string]any{"authority_id": d.authority, "database": db("access")}
	roles := []string{"access", "workspace"}
	main := map[string]any{
		"version": 1, "listeners": listeners, "access": accessSection,
		"workspace": map[string]any{
			"database":      db("workspace"),
			"create_limits": map[string]any{"approved_images": []string{image}, "max_ttl": ttl.String()},
			"provider": map[string]string{"name": "opensandbox", "origin": origin, "ca": providerCA, "execd_ca": execdCA,
				"api_key_file": jsonFile("provider-key.json", map[string]string{"origin": origin, "api_key": apiKey})},
		},
	}
	if withExecution {
		in := listener("inbox")
		d.inboxAddress = in.GRPC
		listeners["inbox"], main["inbox"] = in, map[string]any{"database": db("inbox")}
		roles = append(roles, "inbox")
		grants := make(map[string]string, 2)
		for _, purpose := range []string{"run", "stop"} {
			key := make([]byte, 32)
			_, err := rand.Read(key)
			mustWork(t, err)
			grants[purpose+"_key_file"] = jsonFile(purpose+"-key.json", map[string]any{"purpose": purpose, "authority_id": d.authority, "key": key})
		}
		main["tracked_grants"] = grants
		var enrollments []map[string]any
		for _, purpose := range []string{config.ExecutionLaunchPurpose, config.ExecutionInboxPurpose} {
			scope := config.WorkloadScope{Namespace: namespace, WorkloadID: "worker", Purpose: purpose}
			name := jsonFile(purpose+"-bearer.json", map[string]any{"scope": scope, "authority_id": d.authority, "bearer": d.workerToken})
			enrollments = append(enrollments, map[string]any{"scope": scope, "bearer_file": name})
		}
		executionSection := map[string]any{"database": db("execution"), "credentials": enrollments}
		var control liveListener
		if controlHost == "" {
			control = listener("execution")
		} else {
			control = liveListener{listen(required("AGENT_BOARD_TEST_CONTROL_BIND_HOST")),
				liveKeyPair{Cert: required("AGENT_BOARD_TEST_CONTROL_CERT"), Key: required("AGENT_BOARD_TEST_CONTROL_KEY")}}
			_, port, err := net.SplitHostPort(control.GRPC)
			mustWork(t, err)
			executionSection["control_address"] = net.JoinHostPort(controlHost, port)
			d.controlTrust, err = credentials.NewClientTLSFromFile(required("AGENT_BOARD_TEST_CONTROL_CA"), "")
			mustWork(t, err)
		}
		d.executionAddress = control.GRPC
		if split {
			decision := func(name string, client liveKeyPair) liveListener {
				peer := listener(name)
				entry := map[string]any{"grpc": peer.GRPC, "tls": peer.TLS, "client_ca": caFile, "client_cert": client.Cert}
				if name == "execution-access" {
					accessSection["execution_decision"] = entry
				} else {
					listeners["workspace_execution"] = entry
				}
				return peer
			}
			peer := func(l liveListener) map[string]string {
				return map[string]string{"address": "tls://" + l.GRPC, "ca": caFile, "server_cert": l.TLS.Cert}
			}
			accessClient := cert("execution-access-client", x509.ExtKeyUsageClientAuth)
			accessPeer := decision("execution-access", accessClient)
			workClient := cert("execution-workspace-client", x509.ExtKeyUsageClientAuth)
			executionSection["workspace_client"] = workClient
			executionSection["workspace_peer"] = peer(decision("workspace-execution", workClient))
			executionSection["inbox_peer"] = peer(in)
			d.execution = filepath.Join(dir, jsonFile("execution.json", map[string]any{
				"version": 1, "roles": []string{"execution"},
				"listeners": map[string]any{"grpc": control.GRPC, "tls": control.TLS},
				"access": map[string]any{"authority_id": d.authority, "execution_peer": peer(accessPeer),
					"clients": map[string]liveKeyPair{"execution": accessClient}},
				"execution": executionSection, "tracked_grants": grants,
			}))
		} else {
			roles = append(roles, "execution")
			listeners["execution"], main["execution"] = control, executionSection
		}
	}
	main["roles"] = roles
	d.main = filepath.Join(dir, jsonFile("deployment.json", main))
	if d.execution == "" {
		d.execution = d.main
	}
	configtest.WriteBootstrapFiles(t, dir, files)
	d.trust, err = credentials.NewClientTLSFromFile(filepath.Join(dir, caFile), "")
	mustWork(t, err)
	if d.controlTrust == nil {
		d.controlTrust = d.trust
	}
	return d
}

func (d liveSandboxDeployment) serve(t *testing.T) {
	t.Helper()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan string, 1)
	go func() { done <- app.StartManifest(ctx, d.main, nil) }()
	t.Cleanup(func() {
		stop()
		if category := <-done; category != "" {
			t.Errorf("start manifest: %s", category)
		}
	})
}

func (d liveSandboxDeployment) auth(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, token), grpctransport.AuthorityIDHeader, d.authority)
}

func (d liveSandboxDeployment) workspace(t *testing.T) workspacev1.WorkspaceServiceClient {
	t.Helper()
	conn := liveSandboxConnection(t, d.workspaceAddress, d.trust)
	return workspacev1.NewWorkspaceServiceClient(conn)
}

func (d liveSandboxDeployment) setCreatePolicy(t *testing.T, ctx context.Context, image string, ttl time.Duration) {
	t.Helper()
	client := workspacev1.NewWorkspaceCreatePolicyServiceClient(liveSandboxConnection(t, d.workspaceAddress, d.trust))
	zero := int64(0)
	_, err := client.SetCreatePolicy(ctx, &workspacev1.SetCreatePolicyRequest{
		Namespace: d.namespace, RequestId: "create-policy", ExpectedRevision: &zero,
		Spec: &workspacev1.CreatePolicySpec{DefaultImage: image, AllowedImages: []string{image}, DefaultTtl: durationpb.New(ttl), MaxTtl: durationpb.New(ttl)},
	})
	mustWork(t, err)
}

func (d liveSandboxDeployment) executionClient(t *testing.T, ctx context.Context) executionv1.ExecutionServiceClient {
	t.Helper()
	conn := liveSandboxConnection(t, d.executionAddress, d.controlTrust)
	client := executionv1.NewExecutionWorkloadAssignmentServiceClient(conn)
	zero := int64(0)
	_, err := client.SetWorkloadAssignment(ctx, &executionv1.SetWorkloadAssignmentRequest{
		Namespace: d.namespace, OwnerId: "owner", WorkloadId: "worker", RequestId: "assign-workload", ExpectedRevision: &zero,
	})
	mustWork(t, err)
	return executionv1.NewExecutionServiceClient(conn)
}

func (d liveSandboxDeployment) inbox(t *testing.T) inboxv1.InboxServiceClient {
	t.Helper()
	return inboxv1.NewInboxServiceClient(liveSandboxConnection(t, d.inboxAddress, d.trust))
}

func liveSandboxConnection(t *testing.T, address string, trust credentials.TransportCredentials) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithTransportCredentials(trust),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	return conn
}
