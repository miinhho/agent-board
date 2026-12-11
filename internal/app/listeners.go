package app

import (
	"context"
	"crypto/tls"
	"errors"
	"math"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

const (
	manifestAccessPublic = iota
	manifestInboxPublic
	manifestWorkspacePublic
	manifestExecutionPublic
	manifestGatewayPublic
	manifestInboxDecision
	manifestWorkspaceDecision
	manifestExecutionDecision
	manifestGatewayDecision
	manifestWorkspaceExecution
	manifestGatewayHTTP
	manifestSocketCount
)

func trackedWorkspaceReceiver(peer *bootstrapDecisionReady, commands *workspace.TrackedCommands, opts ...grpc.ServerOption) *grpc.Server {
	config := peer.tls.Clone()
	config.ClientAuth = tls.RequireAndVerifyClientCert
	config.VerifyConnection = bootstrapVerifyPeerLeaf(peer.client)
	config.SessionTicketsDisabled = true
	server := roleGRPC(config, append(opts, grpc.WaitForHandlers(true))...)
	grpctransport.RegisterTrackedWorkspace(server, commands)
	return server
}

// joinedTrackedWorkspace has no TCP listener or caller-selectable dial target.
func joinedTrackedWorkspace(commands *workspace.TrackedCommands, serverOptions []grpc.ServerOption, dialOptions ...grpc.DialOption) (manifestSocket, *grpc.ClientConn, error) {
	const bufferSize = 64 << 10
	listener := bufconn.Listen(bufferSize)
	conn, err := grpc.NewClient("passthrough:///joined-workspace", append(dialOptions,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	if err != nil {
		_ = listener.Close()
		return manifestSocket{}, nil, err
	}
	// Execution has already accepted the task. Its private request adds Attempt
	// fields and environment, so it can exceed the public 4 MiB ingress limit.
	server := roleGRPC(nil, append(serverOptions, grpc.WaitForHandlers(true), grpc.MaxRecvMsgSize(math.MaxInt32))...)
	grpctransport.RegisterTrackedWorkspace(server, commands)
	return manifestSocket{role: Workspace, listener: listener, receiver: server}, conn, nil
}

type roleRPCReceiver interface {
	Serve(net.Listener) error
	Stop()
}

type manifestSocket struct {
	bootstrapListenerReady
	role     Role
	listener net.Listener
	receiver roleRPCReceiver
}

type manifestSockets [manifestSocketCount]manifestSocket

func (r bootstrapReady) sockets() manifestSockets {
	var sockets manifestSockets
	root := bootstrapListenerReady{address: r.Listen, tls: r.RPCTLS}
	public := [...]struct {
		id       int
		role     Role
		selected bool
		listener bootstrapListenerReady
	}{
		{manifestAccessPublic, bootstrapAccessRole, r.Databases[bootstrapAccessRole].Selected(), bootstrapListenerReady{}},
		{manifestInboxPublic, Inbox, r.Databases[Inbox].Selected(), r.inboxListener},
		{manifestWorkspacePublic, Workspace, r.workspace != nil, r.workspaceListener},
		{manifestExecutionPublic, Execution, r.execution != nil, r.executionListener},
		{manifestGatewayPublic, Gateway, r.gateway != nil, r.gatewayListener},
	}
	for _, entry := range public {
		if !entry.selected {
			continue
		}
		listener := entry.listener
		if root.address != "" {
			listener, root = root, bootstrapListenerReady{}
		}
		sockets[entry.id] = manifestSocket{bootstrapListenerReady: listener, role: entry.role}
	}
	for _, entry := range [...]struct {
		id       int
		role     Role
		decision *bootstrapDecisionReady
	}{
		{manifestInboxDecision, bootstrapAccessRole, r.access.inboxDecision},
		{manifestWorkspaceDecision, bootstrapAccessRole, r.access.workspaceDecision},
		{manifestExecutionDecision, bootstrapAccessRole, r.access.executionDecision},
		{manifestGatewayDecision, bootstrapAccessRole, r.access.gatewayDecision},
		{manifestWorkspaceExecution, Workspace, r.workspaceExecution},
	} {
		if entry.decision != nil {
			sockets[entry.id] = manifestSocket{bootstrapListenerReady: entry.decision.bootstrapListenerReady, role: entry.role}
		}
	}
	if r.gateway != nil && r.gateway.http.address != "" {
		sockets[manifestGatewayHTTP] = manifestSocket{bootstrapListenerReady: r.gateway.http, role: Gateway}
	}
	return sockets
}

func (s *manifestSockets) reserve(ctx context.Context) error {
	var config net.ListenConfig
	for i := range s {
		entry := &s[i]
		if entry.address == "" {
			continue
		}
		ln, err := config.Listen(ctx, "tcp", entry.address)
		if err != nil {
			return err
		}
		entry.listener = ln
	}
	return nil
}

func (s *manifestSockets) close() {
	for _, entry := range s {
		if entry.listener != nil {
			_ = entry.listener.Close()
		}
	}
}

func (s *manifestSockets) serve(ctx, openCtx context.Context, cancelOpen context.CancelFunc, workers *execution.Service, stopObservers func()) error {
	done := make(chan error, len(s))
	remaining := 0
	for _, entry := range s {
		if entry.listener == nil {
			continue
		}
		remaining++
		go func() { done <- entry.receiver.Serve(entry.listener) }()
	}
	var err error
	if workers != nil {
		err = workers.Start(openCtx)
	}
	cancelOpen()
	if err == nil {
		select {
		case <-ctx.Done():
		case err = <-done:
			remaining--
		}
	}
	// Keep dependencies available until each dependent has actually joined.
	stopRole := func(role Role) {
		var stopped sync.WaitGroup
		for _, entry := range s {
			if entry.role == role && entry.listener != nil {
				stopped.Go(entry.receiver.Stop)
			}
		}
		stopped.Wait()
	}
	stopRole(Gateway)
	stopRole(Execution)
	if workers != nil {
		err = errors.Join(err, workers.Stop(context.Background()))
	}
	stopRole(Workspace)
	if stopObservers != nil {
		stopObservers()
	}
	stopRole(Inbox)
	stopRole(bootstrapAccessRole)
	for range remaining {
		if next := <-done; err == nil && !errors.Is(next, grpc.ErrServerStopped) {
			err = next
		}
	}
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return nil
	}
	return err
}

type manifestHTTP struct {
	server   *http.Server
	cancel   context.CancelFunc
	gate     sync.Mutex
	closing  bool
	handlers sync.WaitGroup
}

func newManifestHTTP(config *tls.Config, handler http.Handler) *manifestHTTP {
	life, cancel := context.WithCancel(context.Background())
	r := &manifestHTTP{cancel: cancel}
	r.server = gatewayHTTPServer(config, http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.gate.Lock()
		if r.closing {
			r.gate.Unlock()
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		r.handlers.Add(1)
		r.gate.Unlock()
		defer r.handlers.Done()
		handler.ServeHTTP(w, req)
	}))
	r.server.BaseContext = func(net.Listener) context.Context { return life }
	return r
}

func (r *manifestHTTP) Serve(listener net.Listener) error {
	err := r.server.ServeTLS(listener, "", "")
	if errors.Is(err, http.ErrServerClosed) {
		return grpc.ErrServerStopped
	}
	return err
}

func (r *manifestHTTP) Stop() {
	r.gate.Lock()
	r.closing = true
	r.gate.Unlock()
	r.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.server.Shutdown(ctx); err != nil {
		_ = r.server.Close()
	}
	// Shutdown/Close can return while a handler unwinds a blocked read/write.
	// The gate forbids new dependents before this join releases their stores.
	r.handlers.Wait()
}
