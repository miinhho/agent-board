package app

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/apptest"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTrackedWorkspacePeerBoundary(t *testing.T) {
	for _, mode := range []string{"joined", "split"} {
		t.Run(mode, func(t *testing.T) { testTrackedWorkspacePeerBoundary(t, mode == "split") })
	}
}

func testTrackedWorkspacePeerBoundary(t *testing.T, split bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	dir := t.TempDir()
	accessStore, err := accessstorage.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	mustWork(t, err)
	closeAccess := sync.OnceFunc(func() { mustWork(t, accessStore.Close()) })
	t.Cleanup(closeAccess)
	admin := apptest.BootstrapAuthority(t, accessStore)
	const ns = "red"
	_, err = accessStore.CreateNamespace(ctx, admin, "add-red", ns)
	mustWork(t, err)
	owner := apptest.AddPrincipal(t, accessStore, admin, "owner", identity.User, ns, access.Operator)
	worker := apptest.AddPrincipal(t, accessStore, admin, "worker", identity.Workload, ns, access.Member)
	other := apptest.AddPrincipal(t, accessStore, admin, "other", identity.Workload, ns, access.Member)
	issue := func(principal identity.Principal) access.Issuance {
		out, err := accessStore.IssueCredential(ctx, admin, "issue-"+principal.SubjectID, principal, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: principal.SubjectID}, nil
		})
		mustWork(t, err)
		return out
	}
	token, wrongToken := issue(worker), issue(other)
	actor := identity.Actor{Namespace: ns, Principal: owner}
	pin := accessStore.AuthorityID()
	grants, err := auth.NewTrackedGrant(pin, bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32))
	mustWork(t, err)

	type resolutionGate struct{ entered, release chan struct{} }
	var blocked atomic.Pointer[resolutionGate]
	var posts, stops atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sandboxes", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "sandbox", "status": map[string]string{"state": "Running"}, "expiresAt": time.Now().Add(time.Minute)})
	})
	mux.HandleFunc("GET /v1/sandboxes/sandbox/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		if gate := blocked.Swap(nil); gate != nil {
			close(gate.entered)
			select {
			case <-gate.release:
			case <-r.Context().Done():
				return
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"endpoint": "https://" + r.Host + "/execd"})
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch n := posts.Add(1); n {
		case 1:
			var command struct {
				Argv []string
				Envs map[string]string
			}
			if err := json.NewDecoder(r.Body).Decode(&command); err != nil || len(command.Argv) != 1 || command.Argv[0] != "program" || command.Envs["KEY"] != "original" {
				t.Errorf("provider did not receive the original command: %+v, %v", command, err)
			}
			_, _ = io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"completed\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":7}\n\n")
		case 2:
			// Lose the stream before the handle; the reservation alone must fence retry.
		case 3:
			// Lose the result after the handle; exact cleanup must remain possible.
			_, _ = io.WriteString(w, "data: {\"type\":\"init\",\"text\":\"exact\"}\n\n")
		default:
			t.Errorf("unexpected command POST %d", n)
		}
	})
	mux.HandleFunc("DELETE /execd/command", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("id") != "exact" {
			t.Errorf("stop targeted %q", r.URL.Query().Get("id"))
		}
		stops.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /execd/command/status/exact", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "exact", "finished_at": time.Now().UTC()})
	})
	httpProvider := httptest.NewTLSServer(mux)
	defer httpProvider.Close()
	roots := x509.NewCertPool()
	roots.AddCert(httpProvider.Certificate())
	provider, err := opensandbox.New(opensandbox.Config{URL: httpProvider.URL, APIKey: "fixture", TLS: &opensandbox.TLSConfig{
		LifecycleRootCAs: roots, LifecycleServerName: "127.0.0.1", ExecdRootCAs: roots,
	}})
	mustWork(t, err)
	store, err := workspacestorage.OpenSQLiteWithCreatePolicy(ctx, filepath.Join(dir, "workspace.sqlite"))
	mustWork(t, err)
	defer func() { mustWork(t, store.Close()) }()
	mustWork(t, store.SetProvider(ctx, config.WorkspaceProviderName))
	limits := workspace.CreatePolicyLimits{ApprovedImages: []string{"fixture"}, MaxTTL: time.Minute, ApprovedCommandMaxTTL: time.Minute}
	service, err := workspace.NewPolicyService(store, provider, limits, func(_ context.Context, caller identity.Actor) (bool, error) { return caller == actor, nil })
	mustWork(t, err)
	defer service.StopObservers()
	zero := int64(0)
	_, err = service.SetCreatePolicy(ctx, actor, workspace.SetCreatePolicyRequest{RequestID: "policy", ExpectedRevision: &zero,
		Policy: workspace.Config{DefaultImage: "fixture", AllowedImages: []string{"fixture"}, DefaultTTL: time.Minute, MaxTTL: time.Minute}})
	mustWork(t, err)
	space, err := service.Create(ctx, actor, workspace.CreateRequest{OperationID: "workspace"})
	mustWork(t, err)
	var source access.ExecutionPairSource = accessStore
	loseAuthority := closeAccess
	if split {
		accessTLS, workspaceTLS, _ := directWorkspaceTestTLS(t)
		server, err := grpctransport.NewWorkspaceAdmissionServer(accessStore, accessTLS, workspaceTLS.Certificates[0].Leaf)
		mustWork(t, err)
		addr, stop := serveDirectWorkspaceTest(t, server.Serve, server.Stop)
		client, err := grpctransport.NewWorkspaceAdmissionClient(addr, pin, workspaceTLS)
		mustWork(t, err)
		defer func() { mustWork(t, client.Close()) }()
		source, loseAuthority = client, stop
	}
	commands := workspace.NewTrackedCommands(service, grants, pin, source)
	type commandProbe struct{ received, mutated chan struct{} }
	var probe atomic.Pointer[commandProbe]
	checkIsolation := grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if p := probe.Swap(nil); p != nil {
			close(p.received)
			select {
			case <-p.mutated:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			command := req.(*workspacev1.RunCommandRequest)
			if command.GetArgv()[0] != "program" || command.GetEnv()["KEY"] != "original" {
				t.Error("mutating the sender's command changed the received command")
			}
		}
		return next(ctx, req)
	})
	var peer execution.TrackedWorkspace
	if split {
		peer = splitTrackedWorkspace(t, ctx, commands, checkIsolation)
	} else {
		socket, conn, err := joinedTrackedWorkspace(commands, []grpc.ServerOption{checkIsolation})
		mustWork(t, err)
		done := make(chan error, 1)
		go func() { done <- socket.receiver.Serve(socket.listener) }()
		defer func() {
			socket.receiver.Stop()
			mustWork(t, conn.Close())
			if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				t.Error(err)
			}
		}()
		peer = grpctransport.NewTrackedWorkspaceClient(conn)
	}

	target := auth.TrackedTarget{Namespace: ns, Workspace: space.ID, Attempt: "complete"}
	grant, err := grants.IssueRun(actor, worker.SubjectID, space.ID, target.Attempt, time.Now())
	mustWork(t, err)
	launch := command.TrackedLaunch{Target: target, Grant: grant, Bearer: token.Bearer, Argv: []string{"program"}}
	for name, change := range map[string]func(*command.TrackedLaunch){
		"wrong namespace": func(r *command.TrackedLaunch) { r.Target.Namespace = "blue" },
		"wrong attempt":   func(r *command.TrackedLaunch) { r.Target.Attempt = "different" },
		"wrong workspace": func(r *command.TrackedLaunch) { r.Target.Workspace = "different" },
		"invalid grant":   func(r *command.TrackedLaunch) { r.Grant = "invalid" },
	} {
		t.Run(name, func(t *testing.T) {
			changed := launch
			change(&changed)
			_, err := peer.Launch(ctx, changed)
			if status.Code(err) != codes.PermissionDenied || posts.Load() != 0 {
				t.Fatalf("invalid request reached the provider: error=%v posts=%d", err, posts.Load())
			}
		})
	}
	wrong := launch
	wrong.Bearer = wrongToken.Bearer
	result, err := peer.Launch(ctx, wrong)
	if err != nil || result.Refusal != command.LaunchDenied || posts.Load() != 0 {
		t.Fatalf("mismatched workload: result=%+v error=%v posts=%d", result, err, posts.Load())
	}
	isolation := &commandProbe{received: make(chan struct{}), mutated: make(chan struct{})}
	probe.Store(isolation)
	isolated := launch
	isolated.Argv = []string{"program"}
	isolated.Env = map[string]string{"KEY": "original"}
	completed := make(chan error, 1)
	go func() {
		result, err := peer.Launch(ctx, isolated)
		if err == nil && (result.ExitCode != 7 || result.Refusal != 0) {
			err = errors.New("isolated command did not complete with the provider exit code")
		}
		completed <- err
	}()
	select {
	case <-isolation.received:
	case err := <-completed:
		t.Fatalf("command did not reach Workspace: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	isolated.Argv[0], isolated.Env["KEY"] = "changed", "changed"
	close(isolation.mutated)
	mustWork(t, <-completed)
	if posts.Load() != 1 {
		t.Fatalf("authorized launch submitted %d commands, want 1", posts.Load())
	}
	recorded := tracetest.NewSpanRecorder()
	providerTrace := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorded))
	t.Cleanup(func() { mustWork(t, providerTrace.Shutdown(context.Background())) })
	runner := execution.WorkspaceRunner{Workspace: peer, Grants: grants, Tracer: providerTrace.Tracer("tracked-workspace"),
		Bearer: func(caller identity.Actor) string {
			if caller.SubjectID == other.SubjectID {
				return wrongToken.Bearer
			}
			return token.Bearer
		},
		Admit: func(call context.Context, bearer string, owner identity.Actor, worker string) error {
			return execution.AdmitWorkloadPair(call, accessStore, pin, bearer, owner, worker)
		}}
	attempt := execution.AttemptInput{Run: execution.Run{ID: "run", Owner: actor}, Attempt: execution.Attempt{ID: target.Attempt},
		Spec: execution.TaskSpec{WorkspaceID: space.ID, Argv: launch.Argv}, WorkloadID: worker.SubjectID}
	for i, name := range []string{"lost-handle", "lost-outcome"} {
		attempt.Attempt.ID = name
		for range 2 {
			_, err := runner.Run(ctx, attempt)
			var refused *execution.AttemptNotSubmitted
			if err == nil || errors.As(err, &refused) || posts.Load() != int32(i+2) {
				t.Fatalf("%s launch/retry: error=%v posts=%d", name, err, posts.Load())
			}
		}
	}
	refusalAtFence := func(name string, reason execution.AttemptReason, change func()) {
		t.Helper()
		attempt.Attempt.ID = name
		gate := &resolutionGate{entered: make(chan struct{}), release: make(chan struct{})}
		blocked.Store(gate)
		done := make(chan error, 1)
		go func() { _, err := runner.Run(ctx, attempt); done <- err }()
		select {
		case <-gate.entered:
		case err := <-done:
			t.Fatalf("launch did not reach Workspace's provider resolution: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		func() {
			defer close(gate.release)
			change()
		}()
		err := <-done
		var refused *execution.AttemptNotSubmitted
		if !errors.As(err, &refused) || refused.Reason != reason || refused.AttemptID != name || posts.Load() != 3 {
			t.Fatalf("%s at Workspace fence: error=%v posts=%d", name, err, posts.Load())
		}
	}
	refusalAtFence("revoked", execution.AttemptAdmissionDenied, func() {
		_, err := accessStore.RevokeCredential(ctx, admin, "revoke-worker", worker, token.Receipt.Event.Result.Credential.ID)
		mustWork(t, err)
	})
	confirmed, err := runner.StopClaim(ctx, execution.CommandStopClaim{Owner: actor, RunID: attempt.Run.ID,
		AttemptID: "lost-outcome", WorkspaceID: space.ID, WorkloadID: worker.SubjectID, Token: "durable-stop-lease"})
	if err != nil || !confirmed || stops.Load() != 1 {
		t.Fatalf("exact cleanup after revocation: confirmed=%t error=%v stops=%d", confirmed, err, stops.Load())
	}
	attempt.WorkloadID = other.SubjectID
	refusalAtFence("authority-down", execution.AttemptAdmissionUnavailable, loseAuthority)

	// The real peer cases above distinguish a known refusal from transport or
	// provider ambiguity; none should export the returned error text.
	for _, want := range []struct {
		attempt, outcome string
		count            int
	}{
		{"lost-handle", "ambiguous", 2}, {"lost-outcome", "ambiguous", 2},
		{"revoked", "admission_denied", 1}, {"authority-down", "admission_unavailable", 1},
	} {
		count := 0
		for _, span := range recorded.Ended() {
			if span.Name() != "execution.program.run" || !slices.ContainsFunc(span.Attributes(), func(attr attribute.KeyValue) bool {
				return attr.Key == "agent_board.attempt.id" && attr.Value.AsString() == want.attempt
			}) {
				continue
			}
			count++
			if span.Status().Code != otelcodes.Error || span.Status().Description != want.outcome ||
				!slices.ContainsFunc(span.Attributes(), func(attr attribute.KeyValue) bool {
					return attr.Key == "agent_board.attempt.outcome" && attr.Value.AsString() == want.outcome
				}) {
				t.Errorf("attempt %q did not report sanitized outcome %q", want.attempt, want.outcome)
			}
		}
		if count != want.count {
			t.Errorf("attempt %q recorded %d calls, want %d", want.attempt, count, want.count)
		}
	}
}

func splitTrackedWorkspace(t *testing.T, ctx context.Context, commands *workspace.TrackedCommands, opts ...grpc.ServerOption) execution.TrackedWorkspace {
	t.Helper()
	serverTLS, worker, alternate := directWorkspaceTestTLS(t)
	server := trackedWorkspaceReceiver(&config.DecisionReady{
		ListenerReady: config.ListenerReady{TLS: serverTLS}, Client: worker.Certificates[0].Leaf,
	}, commands, opts...)
	addr, _ := serveDirectWorkspaceTest(t, server.Serve, server.Stop)
	dial := func(config *tls.Config) grpctransport.TrackedWorkspaceClient {
		conn, err := dialInstalledPeer(addr, config)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		return grpctransport.NewTrackedWorkspaceClient(conn)
	}
	_, err := dial(alternate).Stop(ctx, command.TrackedStop{})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("unenrolled peer reached Workspace receiver: %v", err)
	}
	badName := worker.Clone()
	badName.ServerName = "wrong-name.invalid"
	badRoot := worker.Clone()
	badRoot.RootCAs = x509.NewCertPool()
	for _, bad := range []*tls.Config{badName, badRoot} {
		_, err := dial(bad).Stop(ctx, command.TrackedStop{})
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("peer with wrong server identity or trust reached Workspace receiver: %v", err)
		}
	}
	return dial(worker)
}

func TestJoinedTrackedWorkspaceDrainsBeforeObservers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	appCtx, shutdown := context.WithCancel(ctx)
	defer shutdown()
	entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	finishHandler := sync.OnceFunc(func() { close(release) })
	defer finishHandler()
	var handlerExited atomic.Bool
	const argSize = 4 << 20
	block := grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		defer handlerExited.Store(true)
		if len(req.(*workspacev1.RunCommandRequest).GetArgv()[0]) != argSize {
			t.Error("private receiver truncated an already admitted task argument")
		}
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return nil, ctx.Err()
	})
	socket, conn, err := joinedTrackedWorkspace(&workspace.TrackedCommands{}, []grpc.ServerOption{block})
	mustWork(t, err)
	defer func() { mustWork(t, conn.Close()) }()
	var sockets manifestSockets
	sockets[manifestWorkspaceExecution] = socket
	defer sockets.close()
	observersStopped := make(chan struct{})
	done := make(chan error, 1)
	application := fx.New(fx.NopLogger, fx.Invoke(func(lc fx.Lifecycle) {
		sockets.register(lc, nil, func() {
			if !handlerExited.Load() {
				t.Error("Workspace observer cleanup ran before the private handler returned")
			}
			close(observersStopped)
		}, done)
	}))
	mustWork(t, application.Start(ctx))
	go func() {
		<-appCtx.Done()
		done <- application.Stop(context.Background())
	}()
	call := make(chan error, 1)
	go func() {
		peer := grpctransport.NewTrackedWorkspaceClient(conn)
		_, err := peer.Launch(ctx, command.TrackedLaunch{Argv: []string{strings.Repeat("a", argSize)}})
		call <- err
	}()
	select {
	case <-entered:
	case err := <-call:
		t.Fatalf("private request did not reach Workspace: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	shutdown()
	apptest.Await(t, ctx, canceled)
	select {
	case <-observersStopped:
		t.Fatal("Workspace observer cleanup ran while the private RPC handler was still active")
	default:
	}
	finishHandler()
	mustWork(t, apptest.Await(t, ctx, done))
	apptest.Await(t, ctx, observersStopped)
	if err := apptest.Await(t, ctx, call); err == nil {
		t.Fatal("in-flight RPC reported success after shutdown")
	}
}
