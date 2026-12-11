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

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/app/config/manifest"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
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

func trackedWorkspaceReceiver(peer *config.DecisionReady, commands *workspace.TrackedCommands, opts ...grpc.ServerOption) *grpc.Server {
	tlsConfig := peer.TLS.Clone()
	tlsConfig.ClientAuth = tls.RequireAndVerifyClientCert
	tlsConfig.VerifyConnection = config.VerifyPeerLeaf(peer.Client)
	tlsConfig.SessionTicketsDisabled = true
	server := roleGRPC(tlsConfig, append(opts, grpc.WaitForHandlers(true))...)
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
	config.ListenerReady
	role     Role
	listener net.Listener
	receiver roleRPCReceiver
}

type manifestSockets [manifestSocketCount]manifestSocket

func manifestSocketPlan(r manifest.Ready) manifestSockets {
	var sockets manifestSockets
	public := [...]struct {
		id       int
		role     Role
		selected bool
	}{
		{manifestAccessPublic, config.Access, r.Databases[config.Access].Selected()},
		{manifestInboxPublic, Inbox, r.Databases[Inbox].Selected()},
		{manifestWorkspacePublic, Workspace, r.Databases[Workspace].Selected()},
		{manifestExecutionPublic, Execution, r.Execution != nil},
		{manifestGatewayPublic, Gateway, r.Gateway != nil},
	}
	for _, entry := range public {
		if !entry.selected {
			continue
		}
		sockets[entry.id] = manifestSocket{ListenerReady: r.PublicListener(entry.role), role: entry.role}
	}
	for _, entry := range [...]struct {
		id       int
		role     Role
		decision *config.DecisionReady
	}{
		{manifestInboxDecision, config.Access, r.Access.InboxDecision},
		{manifestWorkspaceDecision, config.Access, r.Access.WorkspaceDecision},
		{manifestExecutionDecision, config.Access, r.Access.ExecutionDecision},
		{manifestGatewayDecision, config.Access, r.Access.GatewayDecision},
		{manifestWorkspaceExecution, Workspace, r.WorkspaceExecution},
	} {
		if entry.decision != nil {
			sockets[entry.id] = manifestSocket{ListenerReady: entry.decision.ListenerReady, role: entry.role}
		}
	}
	if r.Gateway != nil && r.Gateway.HTTP.Address != "" {
		sockets[manifestGatewayHTTP] = manifestSocket{ListenerReady: r.Gateway.HTTP, role: Gateway}
	}
	return sockets
}

func (s *manifestSockets) reserve(ctx context.Context) error {
	var config net.ListenConfig
	for i := range s {
		entry := &s[i]
		if entry.Address == "" {
			continue
		}
		ln, err := config.Listen(ctx, "tcp", entry.Address)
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

type manifestLifecycle struct {
	fx.In
	Lifecycle fx.Lifecycle
	Execution *executionProcess  `optional:"true"`
	Workspace *workspace.Service `optional:"true"`
}

func (s *manifestSockets) register(lc fx.Lifecycle, execution *executionProcess, stopObservers func(), failures chan<- error) {
	var running sync.WaitGroup
	var workers fx.Hook
	if execution != nil {
		workers = execution.workers
	}
	stop := func(ctx context.Context, workersStarted bool) error {
		s.stopRole(Gateway)
		s.stopRole(Execution)
		var err error
		if workersStarted && workers.OnStop != nil {
			err = workers.OnStop(ctx)
		}
		s.stopRole(Workspace)
		if stopObservers != nil {
			stopObservers()
		}
		s.stopRole(Inbox)
		s.stopRole(config.Access)
		running.Wait()
		return err
	}
	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			for _, entry := range s {
				if entry.listener == nil {
					continue
				}
				running.Go(func() {
					if err := entry.receiver.Serve(entry.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
						select {
						case failures <- err:
						default:
						}
					}
				})
			}
			if workers.OnStart != nil {
				if err := workers.OnStart(ctx); err != nil {
					return errors.Join(err, stop(context.Background(), false))
				}
			}
			return nil
		},
		OnStop: func(ctx context.Context) error { return stop(ctx, true) },
	})
}

// Keep dependencies available until each dependent has actually joined.
func (s *manifestSockets) stopRole(role Role) {
	var stopped sync.WaitGroup
	for _, entry := range s {
		if entry.role == role && entry.listener != nil {
			stopped.Go(entry.receiver.Stop)
		}
	}
	stopped.Wait()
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
	var err error
	if r.server.TLSConfig != nil {
		err = r.server.ServeTLS(listener, "", "")
	} else {
		err = r.server.Serve(listener)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return grpc.ErrServerStopped
	}
	return err
}

func (r *manifestHTTP) Stop() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = r.shutdown(ctx, true)
}

func (r *manifestHTTP) shutdown(ctx context.Context, cancelHandlers bool) error {
	r.gate.Lock()
	r.closing = true
	r.gate.Unlock()
	if cancelHandlers {
		r.cancel()
	}
	err := r.server.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, r.server.Close())
	}
	r.cancel()
	if cancelHandlers {
		// A handler can still be unwinding after Shutdown/Close returns.
		r.handlers.Wait()
	}
	return err
}

func gatewayHTTPServer(config *tls.Config, handler http.Handler) *http.Server {
	return &http.Server{TLSConfig: config, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute, Handler: handler}
}
func roleGRPC(tlsConfig *tls.Config, options ...grpc.ServerOption) *grpc.Server {
	if tlsConfig != nil {
		options = append(options, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	return grpc.NewServer(options...)
}
