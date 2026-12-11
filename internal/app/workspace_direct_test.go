package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestDirectWorkspaceAdmission(t *testing.T) {
	const child = "AGENT_BOARD_TEST_DIRECT_WORKSPACE_TLS"
	if os.Getenv(child) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDirectWorkspaceAdmission$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1", "GODEBUG=x509usefallbackroots=1")
		if found, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated provider TLS fixture: %v\n%s", err, found)
		}
		return
	}
	// Install only the test server trust in this subprocess; the provider uses
	// its real transport and does not receive a substituted HTTP client.
	trust := httptest.NewTLSServer(http.NotFoundHandler())
	roots := x509.NewCertPool()
	roots.AddCert(trust.Certificate())
	trust.Close()
	x509.SetFallbackRoots(roots)
	for _, topology := range []string{"joined", "split"} {
		t.Run(topology, func(t *testing.T) { verifyDirectWorkspace(t, topology == "split") })
	}
}

func verifyDirectWorkspace(t *testing.T, split bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	const ns, oldImage, newImage = "west", "policy:old", "policy:new"
	store, err := accessstorage.OpenSQLite(ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	mustWork(t, err)
	closeStore := sync.OnceFunc(func() { mustWork(t, store.Close()) })
	t.Cleanup(closeStore)
	admin := identity.Principal{Kind: identity.User, SubjectID: "access-admin"}
	owner := identity.Principal{Kind: identity.User, SubjectID: "owner"}
	other := identity.Principal{Kind: identity.User, SubjectID: "other"}
	worker := identity.Principal{Kind: identity.Workload, SubjectID: "owner"}
	adminBearer := access.GenerateBearer()
	intent := access.BootstrapIntent{AuthorityID: store.AuthorityID(), RequestID: "bootstrap", Principal: admin, CredentialID: "admin"}
	boot, err := store.Bootstrap(ctx, intent, adminBearer)
	mustWork(t, err)
	if boot.State != access.BootstrapCommitted {
		t.Fatal("Access bootstrap did not commit")
	}
	_, err = store.CreateNamespace(ctx, adminBearer, "namespace", ns)
	mustWork(t, err)
	issue := func(p identity.Principal, request string) string {
		out, err := store.IssueCredential(ctx, adminBearer, request, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: request}, nil
		})
		mustWork(t, err)
		return out.Bearer
	}
	grant := func(p identity.Principal, request string, role access.Role) {
		_, err := store.SetAssignment(ctx, adminBearer, request, p, ns, role)
		mustWork(t, err)
	}
	ownerBearer, otherBearer, workerBearer := "", "", ""
	for _, row := range []struct {
		p      identity.Principal
		name   string
		role   access.Role
		bearer *string
	}{{owner, "owner", access.Operator, &ownerBearer}, {other, "other", access.Operator, &otherBearer}, {worker, "worker", access.Member, &workerBearer}} {
		_, err := store.CreatePrincipal(ctx, adminBearer, "new-"+row.name, row.p)
		mustWork(t, err)
		grant(row.p, "grant-"+row.name, row.role)
		*row.bearer = issue(row.p, "issue-"+row.name)
	}

	var source access.ScopeSource = store
	loseAuthority := closeStore
	workspaceTLS, userTLS, _ := directWorkspaceTestTLS(t)
	if split {
		accessTLS, workspacePeer, otherPeer := directWorkspaceTestTLS(t)
		receiver, err := grpctransport.NewWorkspaceAdmissionServer(store, accessTLS, workspacePeer.Certificates[0].Leaf)
		mustWork(t, err)
		address, stop := serveDirectWorkspaceTest(t, receiver.Serve, receiver.Stop)
		loseAuthority = stop
		dial := func(config *tls.Config, authority string) *grpctransport.AccessPairClient {
			c, err := grpctransport.NewWorkspaceAdmissionClient(address, authority, config)
			mustWork(t, err)
			t.Cleanup(func() { mustWork(t, c.Close()) })
			return c
		}
		client := dial(workspacePeer, store.AuthorityID())
		source = client
		_, err = client.Admit(ctx, "", ns)
		if !errors.Is(err, access.ErrUnauthenticated) {
			t.Fatalf("Workspace service certificate substituted for caller bearer: %v", err)
		}
		_, err = dial(otherPeer, store.AuthorityID()).Admit(ctx, ownerBearer, ns)
		workspaceStatus(t, err, codes.Unavailable)
		_, err = dial(workspacePeer, "wrong-authority").Admit(ctx, ownerBearer, ns)
		wantAdmissionReason(t, err, "AUTHORITY_MISMATCH")
		publicTLS := workspacePeer.Clone()
		publicTLS.Certificates = nil
		public, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(publicTLS)))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, public.Close()) })
		pinned := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, ownerBearer), grpctransport.AuthorityIDHeader, store.AuthorityID())
		_, err = decisionv1.NewWorkspaceAdmissionClient(public).Admit(pinned, &decisionv1.AdmitRequest{Namespace: ns})
		workspaceStatus(t, err, codes.Unavailable)

		gateway, err := grpctransport.NewSelectedGatewayAdmissionServer(store, accessTLS, otherPeer.Certificates[0].Leaf, nil)
		mustWork(t, err)
		gatewayAddress, _ := serveDirectWorkspaceTest(t, gateway.Serve, gateway.Stop)
		_, err = dialGatewayAdmission(t, gatewayAddress, store.AuthorityID(), otherPeer).Admit(ctx, ownerBearer, ns)
		mustWork(t, err)
		_, err = dialGatewayAdmission(t, gatewayAddress, store.AuthorityID(), workspacePeer).Admit(ctx, ownerBearer, ns)
		workspaceStatus(t, err, codes.Unavailable)
	}

	witness := newDirectWorkspaceProvider(t)
	provider, err := opensandbox.New(opensandbox.Config{URL: witness.server.URL, APIKey: "explicit-provider-key"})
	mustWork(t, err)
	workspaceStore, err := workspacestorage.OpenSQLiteWithCreatePolicy(ctx, filepath.Join(t.TempDir(), "workspace.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, workspaceStore.Close()) })
	mustWork(t, workspaceStore.SetProvider(ctx, config.WorkspaceProviderName))
	service, err := workspace.NewPolicyService(workspaceStore, provider, workspace.CreatePolicyLimits{
		ApprovedImages: []string{oldImage, newImage}, MaxTTL: 5 * time.Minute, ApprovedCommandMaxTTL: time.Minute,
	}, func(ctx context.Context, actor identity.Actor) (bool, error) {
		return rpcauth.IsOperator(ctx, actor), nil
	})
	mustWork(t, err)
	t.Cleanup(service.StopObservers)
	receiver, err := grpctransport.NewManagedWorkspaceReceiver(workspaceTLS, service, store.AuthorityID(), source)
	mustWork(t, err)
	address, _ := serveDirectWorkspaceTest(t, receiver.Serve, receiver.Stop)
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(userTLS)))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, conn.Close()) })
	spaces := workspacev1.NewWorkspaceServiceClient(conn)
	policies := workspacev1.NewWorkspaceCreatePolicyServiceClient(conn)
	ownerCtx := rpcauth.Outgoing(ctx, ownerBearer)
	workerCtx := rpcauth.Outgoing(ctx, workerBearer)
	otherCtx := rpcauth.Outgoing(ctx, otherBearer)
	badTTL := &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "malformed", Ttl: &durationpb.Duration{Nanos: 1_000_000_000}}
	_, err = spaces.CreateWorkspace(workerCtx, badTTL)
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = spaces.CreateWorkspace(ownerCtx, badTTL)
	workspaceStatus(t, err, codes.InvalidArgument)
	_, err = spaces.CreateWorkspace(rpcauth.Outgoing(ctx, "legacy-only-token"), badTTL)
	workspaceStatus(t, err, codes.Unauthenticated)
	_, err = spaces.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "no-policy"})
	workspaceStatus(t, err, codes.FailedPrecondition)
	badPolicy := &workspacev1.SetCreatePolicyRequest{Namespace: ns, RequestId: "bad-policy"}
	_, err = policies.SetCreatePolicy(workerCtx, badPolicy)
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = policies.SetCreatePolicy(rpcauth.Outgoing(ctx, adminBearer), badPolicy)
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = policies.SetCreatePolicy(ownerCtx, badPolicy)
	workspaceStatus(t, err, codes.InvalidArgument)
	witness.requireCounts(t, directProviderCounts{})

	policy := func(id string, revision int64, image string, ttl time.Duration) *workspacev1.SetCreatePolicyRequest {
		return &workspacev1.SetCreatePolicyRequest{Namespace: ns, RequestId: id, ExpectedRevision: &revision,
			Spec: &workspacev1.CreatePolicySpec{DefaultImage: image, AllowedImages: []string{image}, DefaultTtl: durationpb.New(ttl), MaxTtl: durationpb.New(ttl)}}
	}
	initial := policy("initial", 0, oldImage, 3*time.Minute)
	originalReceipt, err := policies.SetCreatePolicy(ownerCtx, initial)
	mustWork(t, err)
	create := &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "old", Image: oldImage, Ttl: durationpb.New(3 * time.Minute)}
	created, err := spaces.CreateWorkspace(ownerCtx, create)
	mustWork(t, err)
	id := created.GetWorkspace().GetId()
	inspect := &workspacev1.InspectWorkspaceRequest{Namespace: ns, WorkspaceId: id, ObserveProvider: true}
	before, err := spaces.InspectWorkspace(ownerCtx, inspect)
	mustWork(t, err)
	if before.GetWorkspace().GetImage() != oldImage || !proto.Equal(before.GetWorkspace().GetRecordedExpiresAt(), created.GetWorkspace().GetExpiresAt()) ||
		!proto.Equal(before.GetProviderObservation().GetProviderExpiresAt(), timestamppb.New(witness.observed)) ||
		proto.Equal(before.GetWorkspace().GetRecordedExpiresAt(), before.GetProviderObservation().GetProviderExpiresAt()) {
		t.Fatalf("expected distinct recorded and observed provider expiry for %s: %v", id, before)
	}
	counts := directProviderCounts{creates: 1, gets: 1}
	witness.requireCounts(t, counts)
	for _, target := range []string{id, "absent"} {
		_, err := spaces.GetWorkspace(otherCtx, &workspacev1.GetWorkspaceRequest{Namespace: ns, WorkspaceId: target})
		workspaceStatus(t, err, codes.NotFound)
		_, err = spaces.InspectWorkspace(otherCtx, &workspacev1.InspectWorkspaceRequest{Namespace: ns, WorkspaceId: target, ObserveProvider: true})
		workspaceStatus(t, err, codes.NotFound)
		_, err = spaces.DeleteWorkspace(otherCtx, &workspacev1.DeleteWorkspaceRequest{Namespace: ns, WorkspaceId: target})
		workspaceStatus(t, err, codes.NotFound)
		_, err = spaces.RunCommand(otherCtx, &workspacev1.RunCommandRequest{Namespace: ns, WorkspaceId: target})
		workspaceStatus(t, err, codes.NotFound)
	}
	page, err := spaces.ListWorkspaces(otherCtx, &workspacev1.ListWorkspacesRequest{Namespace: ns})
	mustWork(t, err)
	if len(page.GetWorkspaces()) != 0 {
		t.Fatalf("operator saw a foreign binding: %v", page)
	}
	_, err = spaces.RunCommand(workerCtx, &workspacev1.RunCommandRequest{Namespace: ns, WorkspaceId: id})
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = spaces.RunCommand(ownerCtx, &workspacev1.RunCommandRequest{Namespace: ns, WorkspaceId: id})
	workspaceStatus(t, err, codes.InvalidArgument)
	_, err = spaces.RunCommand(ownerCtx, &workspacev1.RunCommandRequest{Namespace: ns, WorkspaceId: id, AttemptId: "attempt", Argv: []string{"run"}})
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = spaces.RunCommand(metadata.AppendToOutgoingContext(ownerCtx, grpctransport.WorkspaceDelegationHeader, "not-direct"), &workspacev1.RunCommandRequest{Namespace: ns, WorkspaceId: id, Argv: []string{"run"}})
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = spaces.StopAttemptCommand(ownerCtx, &workspacev1.StopAttemptCommandRequest{Namespace: ns, WorkspaceId: id, AttemptId: "attempt"})
	workspaceStatus(t, err, codes.Unimplemented)
	witness.requireCounts(t, counts)

	updated, err := policies.SetCreatePolicy(otherCtx, policy("updated", 1, newImage, time.Minute))
	mustWork(t, err)
	remove := func(request string) {
		_, err := store.RemoveAssignment(ctx, adminBearer, request, owner, ns)
		mustWork(t, err)
	}
	remove("revoke-replay-scope")
	_, err = spaces.CreateWorkspace(ownerCtx, create)
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = policies.SetCreatePolicy(ownerCtx, initial)
	workspaceStatus(t, err, codes.PermissionDenied)
	_, err = spaces.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "rejected", Image: oldImage, Ttl: durationpb.New(3 * time.Minute)})
	workspaceStatus(t, err, codes.PermissionDenied)
	witness.requireCounts(t, counts)
	oldCredential, err := store.GetCaller(ctx, ownerBearer)
	mustWork(t, err)
	_, err = store.RevokeCredential(ctx, adminBearer, "revoke-original-bearer", owner, oldCredential.CredentialID)
	mustWork(t, err)
	_, err = spaces.CreateWorkspace(ownerCtx, create)
	workspaceStatus(t, err, codes.Unauthenticated)
	_, err = policies.SetCreatePolicy(ownerCtx, initial)
	workspaceStatus(t, err, codes.Unauthenticated)
	witness.requireCounts(t, counts)
	grant(owner, "reauthorize", access.Operator)
	ownerCtx = rpcauth.Outgoing(ctx, issue(owner, "issue-replacement"))
	replay, err := spaces.CreateWorkspace(ownerCtx, create)
	mustWork(t, err)
	if replay.GetWorkspace().GetId() != id || replay.GetWorkspace().GetImage() != oldImage ||
		!proto.Equal(replay.GetWorkspace().GetExpiresAt(), before.GetProviderObservation().GetProviderExpiresAt()) {
		t.Fatalf("reauthorized replay did not recover the old binding and live expiry: %v", replay)
	}
	counts.gets++
	after, err := spaces.InspectWorkspace(ownerCtx, inspect)
	mustWork(t, err)
	counts.gets++
	if !proto.Equal(after.GetWorkspace(), before.GetWorkspace()) ||
		!proto.Equal(after.GetProviderObservation().GetProviderExpiresAt(), before.GetProviderObservation().GetProviderExpiresAt()) {
		t.Fatalf("replay altered recorded or provider expiry: %v before %v", after, before)
	}
	oldReceipt, err := policies.SetCreatePolicy(ownerCtx, initial)
	mustWork(t, err)
	current, err := policies.GetCreatePolicy(ownerCtx, &workspacev1.GetCreatePolicyRequest{Namespace: ns})
	mustWork(t, err)
	if !proto.Equal(oldReceipt, originalReceipt) || !proto.Equal(current.GetPolicy(), updated.GetPolicy()) {
		t.Fatalf("reauthorized replay rewrote its receipt or current policy: %v, %v", oldReceipt, current)
	}
	_, err = spaces.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "fresh-old", Image: oldImage, Ttl: durationpb.New(3 * time.Minute)})
	workspaceStatus(t, err, codes.InvalidArgument)
	witness.requireCounts(t, counts)
	fresh, err := spaces.CreateWorkspace(ownerCtx, &workspacev1.CreateWorkspaceRequest{Namespace: ns, OperationId: "rejected"})
	mustWork(t, err)
	counts.creates++
	target, decoy := "provider-"+id, "provider-"+fresh.GetWorkspace().GetId()
	if target == decoy {
		t.Fatal("expected distinct bindings for the same owner")
	}
	witness.requireCreations(t, directCreation{id: target, image: oldImage, ttl: 180},
		directCreation{id: decoy, image: newImage, ttl: 60})

	run := &workspacev1.RunCommandRequest{Namespace: ns, WorkspaceId: id, Argv: []string{"program"}}
	workspaceStatus(t, witness.heldRun(t, ctx, target, func() { remove("revoke-at-resolution") }, func() error {
		_, err := spaces.RunCommand(ownerCtx, run)
		return err
	}), codes.PermissionDenied)
	counts.resolves++
	witness.requireCounts(t, counts)
	grant(owner, "restore-after-resolution", access.Member)
	finished, err := spaces.RunCommand(ownerCtx, run)
	mustWork(t, err)
	if finished.GetExitCode() != 7 {
		t.Fatalf("unexpected provider exit: %v", finished)
	}
	counts.resolves++
	counts.submits++
	runLoss := &workspacev1.RunCommandRequest{Namespace: ns, WorkspaceId: id, Argv: []string{"lost-response"}}
	_, err = spaces.RunCommand(ownerCtx, runLoss)
	workspaceStatus(t, err, codes.Internal)
	counts.resolves++
	counts.submits++
	witness.requireCounts(t, counts)
	workspaceStatus(t, witness.heldRun(t, ctx, target, loseAuthority, func() error {
		_, err := spaces.RunCommand(ownerCtx, run)
		return err
	}), codes.Unavailable)
	counts.resolves++
	_, err = spaces.CreateWorkspace(ownerCtx, create)
	workspaceStatus(t, err, codes.Unavailable)
	witness.requireCounts(t, counts)
	witness.requireSubmissions(t, target, decoy, "program", "lost-response")
}

func workspaceStatus(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("status %v, want %v: %v", got, want, err)
	}
}

func serveDirectWorkspaceTest(t *testing.T, serve func(net.Listener) error, shutdown func()) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	mustWork(t, err)
	done := make(chan error, 1)
	go func() { done <- serve(listener) }()
	stop := sync.OnceFunc(func() { shutdown(); mustWork(t, <-done) })
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

func directWorkspaceTestTLS(t *testing.T) (server, primary, alternate *tls.Config) {
	t.Helper()
	const host = "127.0.0.1"
	dir := t.TempDir()
	serverCA, serverKey := writeTestTLSIssuer(t, dir, "server")
	clientCA, clientKey := writeTestTLSIssuer(t, dir, "client")
	writeSplitTLSLeaf(t, dir, "receiver", host, serverCA, serverKey)
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "receiver-leaf.pem"), filepath.Join(dir, "receiver-key.pem"))
	mustWork(t, err)
	roots := func(issuer string) *x509.CertPool {
		t.Helper()
		pem, err := os.ReadFile(filepath.Join(dir, issuer+"-ca.pem"))
		mustWork(t, err)
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			t.Fatal("no fixture CA certificate")
		}
		return pool
	}
	serverRoots, clientRoots := roots("server"), roots("client")
	server = &tls.Config{Certificates: []tls.Certificate{cert}, ClientAuth: tls.VerifyClientCertIfGiven, ClientCAs: clientRoots, MinVersion: tls.VersionTLS12}
	primary = &tls.Config{Certificates: []tls.Certificate{admissionClientCertificate(t, clientCA, clientKey)}, RootCAs: serverRoots, ServerName: host, MinVersion: tls.VersionTLS12}
	alternate = primary.Clone()
	alternate.Certificates = []tls.Certificate{admissionClientCertificate(t, clientCA, clientKey)}
	return server, primary, alternate
}

type directProviderCounts struct{ creates, gets, deletes, resolves, submits int }
type directCreation struct {
	id    string
	image string
	ttl   int
}
type directResolution struct {
	entered chan string
	release chan struct{}
}

type directSubmission struct{ binding, program string }

type directWorkspaceProvider struct {
	server            *httptest.Server
	expires, observed time.Time
	mu                sync.Mutex
	counts            directProviderCounts
	creations         []directCreation
	rawSubmissions    []string
	submissions       []directSubmission
	hold              *directResolution
}

func newDirectWorkspaceProvider(t *testing.T) *directWorkspaceProvider {
	t.Helper()
	p := &directWorkspaceProvider{expires: time.Now().UTC().Truncate(time.Second).Add(4 * time.Minute)}
	p.observed = p.expires.Add(-15 * time.Second)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.counts.creates++
		p.mu.Unlock()
		var in struct {
			Image    struct{ URI string }
			Timeout  int
			Metadata map[string]string
		}
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "explicit-provider-key" || json.NewDecoder(r.Body).Decode(&in) != nil || in.Metadata["agent-board-workspace"] == "" {
			http.Error(w, "bad create request", http.StatusBadRequest)
			return
		}
		id := "provider-" + in.Metadata["agent-board-workspace"]
		p.mu.Lock()
		p.creations = append(p.creations, directCreation{id: id, image: in.Image.URI, ttl: in.Timeout})
		p.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		if err := json.NewEncoder(w).Encode(map[string]any{"id": id, "status": map[string]string{"state": "Running"}, "expiresAt": p.expires}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.counts.gets++
		found := p.hasBinding(r.PathValue("id"))
		p.mu.Unlock()
		if !found {
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(map[string]any{"id": r.PathValue("id"), "status": map[string]string{"state": "Running"}, "expiresAt": p.observed}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("DELETE /v1/sandboxes/{id}", func(w http.ResponseWriter, _ *http.Request) {
		p.mu.Lock()
		p.counts.deletes++
		p.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /v1/sandboxes/{id}/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		binding := r.PathValue("id")
		p.mu.Lock()
		p.counts.resolves++
		found := p.hasBinding(binding)
		hold := p.hold
		p.hold = nil
		p.mu.Unlock()
		if !found {
			t.Error("command resolution used a different provider binding")
			http.NotFound(w, r)
			return
		}
		if hold != nil {
			hold.entered <- binding
			select {
			case <-hold.release:
			case <-r.Context().Done():
				return
			}
		}
		if err := json.NewEncoder(w).Encode(map[string]string{"endpoint": r.Host + "/execd/" + binding}); err != nil {
			t.Error(err)
		}
	})
	mux.HandleFunc("POST /execd/{id}/command", func(w http.ResponseWriter, r *http.Request) {
		binding := r.PathValue("id")
		p.mu.Lock()
		p.counts.submits++
		p.rawSubmissions = append(p.rawSubmissions, binding)
		found := p.hasBinding(binding)
		p.mu.Unlock()
		var in struct{ Argv []string }
		if !found || json.NewDecoder(r.Body).Decode(&in) != nil || len(in.Argv) != 1 || r.Header.Get("OPEN-SANDBOX-API-KEY") != "" {
			http.Error(w, "bad command request", http.StatusBadRequest)
			return
		}
		p.mu.Lock()
		p.submissions = append(p.submissions, directSubmission{binding: binding, program: in.Argv[0]})
		p.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		if in.Argv[0] == "lost-response" {
			// Provider has accepted the exact submission but sends no exit frame.
			_, _ = io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"known-start\"}\n\n")
			return
		}
		_, _ = io.WriteString(w, "data: {\"type\":\"execution_complete\",\"exit_code\":7}\n\n")
	})
	p.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(p.server.Close)
	return p
}

func (p *directWorkspaceProvider) hasBinding(id string) bool {
	return slices.ContainsFunc(p.creations, func(creation directCreation) bool { return creation.id == id })
}

func (p *directWorkspaceProvider) requireCounts(t *testing.T, want directProviderCounts) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.counts != want {
		t.Fatalf("raw provider requests %+v, want %+v", p.counts, want)
	}
}

func (p *directWorkspaceProvider) requireSubmissions(t *testing.T, target, decoy string, programs ...string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if slices.Contains(p.rawSubmissions, decoy) {
		t.Fatalf("same-owner decoy %q received a raw command POST", decoy)
	}
	if len(p.rawSubmissions) != len(programs) || len(p.submissions) != len(programs) {
		t.Fatalf("raw bindings %v, accepted submissions %+v, want %d requests", p.rawSubmissions, p.submissions, len(programs))
	}
	for i, program := range programs {
		if p.rawSubmissions[i] != target || p.submissions[i] != (directSubmission{binding: target, program: program}) {
			t.Fatalf("submission %d: raw binding %q, accepted %+v, want %q on %q", i, p.rawSubmissions[i], p.submissions[i], program, target)
		}
	}
}

func (p *directWorkspaceProvider) requireCreations(t *testing.T, old, updated directCreation) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.creations) != 2 || p.creations[0] != old || p.creations[1] != updated {
		t.Fatalf("accepted provider creates %+v, want %+v then %+v", p.creations, old, updated)
	}
}

func (p *directWorkspaceProvider) heldRun(t *testing.T, ctx context.Context, target string, change func(), run func() error) error {
	t.Helper()
	hold := &directResolution{entered: make(chan string, 1), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(hold.release) })
	defer release()
	p.mu.Lock()
	p.hold = hold
	p.mu.Unlock()
	out := make(chan error, 1)
	go func() { out <- run() }()
	select {
	case binding := <-hold.entered:
		if binding != target {
			t.Fatalf("command resolved provider binding %q, want %q", binding, target)
		}
	case err := <-out:
		t.Fatalf("command ended before provider resolution: %v", err)
	case <-ctx.Done():
		t.Fatal("provider resolution not observed")
	}
	change()
	release()
	select {
	case err := <-out:
		return err
	case <-ctx.Done():
		t.Fatal("command did not resolve after authority changed")
		return ctx.Err()
	}
}
