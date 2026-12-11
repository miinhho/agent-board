package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/execution/inboxclient"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func configuredOptions(cfg Config) (fx.Option, error) {
	settings, err := resolveSettings(cfg)
	if err != nil {
		return nil, err
	}
	programs, err := compileRuntimePrograms(context.Background(), settings.Runtimes)
	if err != nil {
		return nil, err
	}
	return resolvedOptions(cfg, settings, programs)
}

func resolvedOptions(cfg Config, settings resolvedSettings, programs runtimePrograms) (fx.Option, error) {
	if settings.gatewayAdmission != nil {
		if len(settings.Roles) != 1 || settings.Roles[0] != Gateway || settings.Gateway == nil ||
			settings.gatewayAdmission.authority == "" || settings.gatewayAdmission.source == nil || settings.gatewayAdmission.caller == nil {
			return nil, errors.Join(errors.New("direct admission requires Gateway-only settings and an Access authority"), programs.close(context.Background()))
		}
		if settings.Gateway.A2APush != nil || len(settings.RemoteCommands) != 0 || len(programs) != 0 {
			return nil, errors.Join(errors.New("direct Gateway admission does not support push or command delegation"), programs.close(context.Background()))
		}
	}
	graph := assembly{configured: settings, programs: programs}
	base, err := options(cfg, graph.modules())
	if err != nil {
		return nil, errors.Join(err, programs.close(context.Background()))
	}
	resources := &buildResources{}
	if len(programs) != 0 {
		resources.pending = append(resources.pending, programs.close)
	}
	return fx.Options(
		base,
		fx.Supply(resources),
		fx.Supply(databaseStartupTimeout(10*time.Second)),
		fx.ErrorHook(resources),
		fx.Provide(newAppTelemetry),
		fx.Decorate(func(tel *telemetry) *grpc.Server {
			if admission := settings.gatewayAdmission; admission != nil {
				unary, stream := grpctransport.LiveNamespace(admission.admit)
				return roleGRPC(settings.RPCTLS, append(tel.serverOptions(), grpc.ChainUnaryInterceptor(unary), grpc.ChainStreamInterceptor(stream))...)
			}
			return configuredGRPC(settings.RPCTLS, settings.Credentials, settings.Identity, tel.serverOptions()...)
		}),
		fx.Invoke(resources.useLifecycle, registerReadiness, func(server *grpc.Server) {
			registerAccessCaller(server, settings.Identity, settings.gatewayAdmission)
		}),
	), nil
}

func registerReadiness(lifecycle fx.Lifecycle, transport *transport) {
	lifecycle.Append(fx.Hook{
		OnStart: func(context.Context) error {
			transport.health.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
			return nil
		},
		OnStop: func(context.Context) error {
			transport.health.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
			return nil
		},
	})
}

func (a assembly) gatewayModule() fx.Option {
	settings := a.configured
	shared := fx.Provide(func(in struct {
		fx.In
		RoleResources
		Commands *commandRouter
	}) (*gateway.Service, error) {
		ctx, cancel := a.opening(in.Timeout)
		defer cancel()
		db, err := a.database(Gateway)
		if err != nil {
			return nil, err
		}
		var approvals gateway.CommandApproval
		operator := gateway.OperatorPolicy(rpcauth.IsOperator)
		if a.installed != nil {
			approvals = in.Commands.Approves
		} else if settings.gatewayAdmission == nil {
			operator = func(_ context.Context, actor identity.Actor) bool { return settings.Identity.IsOperator(actor) }
		}
		service, store, err := buildGateway(ctx, db, operator, approvals)
		if err != nil {
			return nil, err
		}
		a.own(in.RoleResources, func(context.Context) error { return store.Close() })
		return service, nil
	})
	programs := fx.Provide(func(lc fx.Lifecycle) runtimePrograms {
		if a.installed == nil && len(a.programs) != 0 {
			lc.Append(fx.Hook{OnStop: a.programs.close})
		}
		return a.programs
	})
	if a.installed != nil {
		return fx.Options(shared, programs,
			fx.Provide(func(in struct {
				fx.In
				Workspace *workspace.Service `optional:"true"`
				Programs  runtimePrograms
			}) *commandRouter {
				return newInstalledCommandRouter(in.Workspace, a.installed.Workspace, a.installed.Gateway.WorkspaceBindings, in.Programs)
			}),
			fx.Invoke(func(service *gateway.Service, commands *commandRouter, tel *telemetry, peers installedPeers) error {
				return a.mountGateway(service, commands, tel, peers)
			}),
		)
	}
	return fx.Options(shared, programs,
		fx.Provide(func(in commandRouterInputs, programs runtimePrograms) (*commandRouter, error) {
			return newCommandRouter(in, settings, programs)
		}),
		fx.Provide(newGatewayProtocols, newGatewayDirectTransport, newCardDiscoveryTransport),
		fx.Invoke(func(server *grpc.Server, service *gateway.Service, commands *commandRouter, protocols gatewayProtocols, discovery cardDiscoveryTransport) {
			cards := gateway.NewCardRegistrar(service, settings.Gateway.A2ACardTargets, discovery.Transport)
			gatewayv1.RegisterGatewayServiceServer(server, grpctransport.NewGatewayServer(service, commands, protocols.mcp, cards))
		}),
		fx.Provide(func(shutdown fx.Shutdowner, service *gateway.Service, commands *commandRouter, protocols gatewayProtocols) (*gatewayHTTP, error) {
			return newGatewayHTTP(shutdown, settings, service, commands, protocols)
		}),
	)
}

type cardDiscoveryTransport struct{ *http.Transport }

func newCardDiscoveryTransport() cardDiscoveryTransport {
	// Do not inherit the outbound proxy or credentials of another adapter.
	return cardDiscoveryTransport{&http.Transport{
		TLSClientConfig:   &tls.Config{MinVersion: tls.VersionTLS12},
		DisableKeepAlives: true,
	}}
}

type gatewayDirectTransport struct{ *http.Transport }

func newGatewayDirectTransport(lifecycle fx.Lifecycle) gatewayDirectTransport {
	tr := directhttp.NewTransport()
	lifecycle.Append(fx.StopHook(tr.CloseIdleConnections))
	return gatewayDirectTransport{tr}
}

type gatewayProtocols struct {
	mcp mcphttp.Adapter
	a2a http.RoundTripper
	tel *gatewayTelemetry
}

func newGatewayProtocols(t *telemetry, direct gatewayDirectTransport) (gatewayProtocols, error) {
	return gatewayProtocolsWithTransport(t, direct.Transport)
}

func gatewayProtocolsWithTransport(t *telemetry, upstream http.RoundTripper) (gatewayProtocols, error) {
	observations, err := newGatewayTelemetry(t)
	if err != nil {
		return gatewayProtocols{}, err
	}
	return gatewayProtocols{
		mcp: mcphttp.NewAdapter(observations.upstreamTransport("mcp", upstream)),
		a2a: observations.upstreamTransport("a2a", upstream),
		tel: observations,
	}, nil
}

type gatewayHTTP struct {
	fx.Hook
	address net.Addr
}

func gatewayHTTPHandler(settings resolvedSettings, service *gateway.Service, commands *commandRouter, protocols gatewayProtocols, relay *a2ahttp.PushRelay) (http.Handler, error) {
	cfg := settings.Gateway
	scopeRoute := func(name string, next http.Handler) http.Handler {
		return settings.gatewayHTTPAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if ctx, ok := settings.admitGatewayHTTP(w, r, name); ok {
				next.ServeHTTP(w, r.WithContext(ctx))
			}
		}))
	}
	scopedActor := func(ctx context.Context) (identity.Actor, bool) {
		actor, err := rpcauth.Actor(ctx)
		return actor, err == nil
	}
	routes := make(map[string]http.Handler, len(cfg.MCP)+len(cfg.A2A))
	for path, route := range cfg.MCP {
		handler, err := protocols.mcp.NewHandler(service, route.VirtualServerID, scopedActor, commands)
		if err != nil {
			return nil, err
		}
		routes[path] = protocols.tel.handler("mcp", scopeRoute(route.Namespace, handler))
	}
	if cfg.A2APush != nil {
		var err error
		relay, err = a2ahttp.NewPushRelay(service, *cfg.A2APush, protocols.a2a, func(actor identity.Actor) bool {
			_, err := settings.Identity.Admit(actor.Namespace, actor.Principal)
			return err == nil
		})
		if err != nil {
			return nil, err
		}
	}
	if relay != nil {
		routes[relay.Path()] = relay
	}
	verification := mountA2AOperator(settings, service, routes)
	for path, route := range cfg.A2A {
		var handler http.Handler
		var err error
		if verification != nil {
			handler, err = verification.NewHandler(service, path, scopedActor, protocols.a2a, relay)
		} else if relay != nil {
			handler, err = relay.Handler(route.CapabilityID, scopedActor, protocols.a2a)
		} else {
			handler, err = a2ahttp.NewHandlerWithTransport(service, route.CapabilityID, scopedActor, protocols.a2a)
		}
		if err != nil {
			return nil, err
		}
		routes[path] = protocols.tel.handler("a2a", scopeRoute(route.Namespace, handler))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handler := routes[r.URL.Path]; handler != nil {
			handler.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	}), nil
}

func newGatewayHTTP(shutdown fx.Shutdowner, settings resolvedSettings, service *gateway.Service, commands *commandRouter, protocols gatewayProtocols) (*gatewayHTTP, error) {
	cfg := settings.Gateway
	if cfg.HTTPListen == "" {
		return nil, nil
	}
	handler, err := gatewayHTTPHandler(settings, service, commands, protocols, nil)
	if err != nil {
		return nil, err
	}
	server := gatewayHTTPServer(settings.RPCTLS, handler)
	bound := new(gatewayHTTP)
	bound.Hook = fx.Hook{
		OnStart: func(ctx context.Context) error {
			var listen net.ListenConfig
			listener, err := listen.Listen(ctx, "tcp", cfg.HTTPListen)
			if err != nil {
				return err
			}
			bound.address = listener.Addr()
			slog.Info("Gateway HTTP listening", "address", bound.address.String())
			go func() {
				var err error
				if server.TLSConfig != nil {
					err = server.ServeTLS(listener, "", "")
				} else {
					err = server.Serve(listener)
				}
				if err != nil && !errors.Is(err, http.ErrServerClosed) {
					slog.Error("Gateway HTTP stopped", "error", err)
					if err := shutdown.Shutdown(fx.ExitCode(1)); err != nil {
						slog.Error("requesting shutdown", "error", err)
					}
				}
			}()
			return nil
		},
		OnStop: func(ctx context.Context) error {
			if err := server.Shutdown(ctx); err != nil {
				return errors.Join(err, server.Close())
			}
			return nil
		},
	}
	return bound, nil
}

func gatewayHTTPServer(config *tls.Config, handler http.Handler) *http.Server {
	return &http.Server{TLSConfig: config, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute, Handler: handler}
}

type componentStarts struct {
	fx.In
	Lifecycle fx.Lifecycle
	Gateway   *gatewayHTTP      `optional:"true"`
	Execution *executionProcess `optional:"true"`
}

func startComponents(components componentStarts) {
	if components.Gateway != nil {
		components.Lifecycle.Append(components.Gateway.Hook)
	}
	if components.Execution != nil {
		components.Lifecycle.Append(components.Execution.workers)
	}
}

func (a assembly) workspaceModule() fx.Option {
	shared := fx.Provide(func(in struct {
		fx.In
		RoleResources
		Peers installedPeers `optional:"true"`
	}) (*workspace.Service, *workspaceCommands, managedWorkspace, error) {
		ctx, cancel := a.opening(in.Timeout)
		defer cancel()
		db, err := a.database(Workspace)
		if err != nil {
			return nil, nil, managedWorkspace{}, err
		}
		settings := a.configured
		provider := settings.WorkspaceProvider
		var limits *workspace.CreatePolicyLimits
		commands := settings.WorkspaceCommands
		if a.installed != nil {
			cfg := a.installed.Workspace
			provider = opensandbox.Config{URL: cfg.Origin, APIKey: cfg.APIKey, TLS: &opensandbox.TLSConfig{
				LifecycleRootCAs: cfg.TLS.RootCAs, LifecycleServerName: cfg.TLS.ServerName, ExecdRootCAs: cfg.ExecdRoots,
			}}
			limits, commands = cfg.Limits, cfg.Commands
		}
		base, managed, store, err := buildWorkspace(ctx, db, provider, settings.WorkspaceConfig, limits)
		if err != nil {
			return nil, nil, managedWorkspace{}, err
		}
		stopObservers := sync.OnceFunc(base.StopObservers)
		a.own(in.RoleResources, func(context.Context) error {
			stopObservers()
			return store.Close()
		})
		var peer managedWorkspace
		if a.installed != nil {
			a.activation.stopObservers = stopObservers
			peer, err = a.mountWorkspace(managed, in.Peers, in.Telemetry)
			if err != nil {
				return nil, nil, managedWorkspace{}, err
			}
		}
		return base, newWorkspaceCommands(base, commands), peer, nil
	})
	if a.installed != nil {
		return fx.Options(shared, fx.Invoke(func(*workspace.Service) {}))
	}
	settings := a.configured
	return fx.Options(shared, fx.Invoke(func(server *grpc.Server, service *workspace.Service, commands *workspaceCommands) {
		workspacev1.RegisterWorkspaceServiceServer(server, grpctransport.NewWorkspaceServer(service, settings.WorkspaceDelegation, settings.Identity))
		if len(settings.WorkspaceCommands) != 0 {
			workspacev1.RegisterApprovedCommandServiceServer(server, grpctransport.NewApprovedCommandServer(commands.invoke, settings.CommandDelegation, settings.Identity))
		}
	}))
}

func (a assembly) inboxModule() fx.Option {
	shared := fx.Provide(func(in struct {
		fx.In
		RoleResources
		Peers installedPeers `optional:"true"`
	}) (*inbox.Service, error) {
		ctx, cancel := a.opening(in.Timeout)
		defer cancel()
		db, err := a.database(Inbox)
		if err != nil {
			return nil, err
		}
		lease, policy := a.configured.InboxLease, a.configured.Identity
		var live *inboxLiveIngress
		if a.installed != nil {
			decisions, err := in.Peers.inboxAuthority()
			if err != nil {
				return nil, err
			}
			lease = a.installed.InboxLease
			live = &inboxLiveIngress{authority: a.installed.Access.AuthorityID, decisions: decisions,
				tls: a.sockets[manifestInboxPublic].TLS, options: in.Telemetry.serverOptions()}
		}
		service, server, store, err := buildInbox(ctx, db, lease, policy, live)
		if err != nil {
			return nil, err
		}
		a.own(in.RoleResources, func(context.Context) error { return store.Close() })
		if a.installed != nil {
			a.sockets[manifestInboxPublic].receiver = server
		}
		return service, nil
	})
	if a.installed != nil {
		return fx.Options(shared, fx.Invoke(func(*inbox.Service) {}))
	}
	return fx.Options(shared, fx.Invoke(func(server *grpc.Server, service *inbox.Service) {
		inboxv1.RegisterInboxServiceServer(server, grpctransport.NewConfiguredInbox(service))
	}))
}

type executionTargets struct {
	fx.In
	RoleResources
	Inbox     *inbox.Service     `optional:"true"`
	Peers     installedPeers     `optional:"true"`
	Tracked   managedWorkspace   `optional:"true"`
	Workspace *workspace.Service `optional:"true"`
}

type executionProcess struct {
	service *execution.Service
	workers fx.Hook
}

func (a assembly) executionModule() fx.Option {
	settings := a.configured
	shared := fx.Provide(func(targets executionTargets) (*executionProcess, error) {
		ctx, cancel := a.opening(targets.Timeout)
		defer cancel()
		db, err := a.database(Execution)
		if err != nil {
			return nil, err
		}
		tel := targets.Telemetry
		tracer := tel.programTracer()
		observe, err := tel.signalObserver()
		if err != nil {
			return nil, err
		}
		cfg := execution.Config{Tracer: tracer, ObserveSignal: observe}
		var admission execution.WorkloadAssignmentAdmission
		var decisions installedExecutionAuthority
		var closeConnections func() error
		if a.installed != nil {
			decisions, admission, err = a.managedExecution(targets, &cfg)
		} else {
			closeConnections, err = a.configuredExecution(targets, &cfg)
		}
		if err != nil {
			return nil, err
		}
		service, assignments, err := buildExecution(ctx, db, cfg, admission)
		if err != nil {
			if closeConnections != nil {
				err = errors.Join(err, closeConnections())
			}
			return nil, fmt.Errorf("open Execution database: %w", err)
		}
		started := false
		a.own(targets.RoleResources, func(context.Context) error {
			// A configured Stop timeout does not make the store safe to close.
			if started {
				return nil
			}
			err := service.Close()
			if closeConnections != nil {
				err = errors.Join(err, closeConnections())
			}
			return err
		})
		if a.installed != nil {
			socket := &a.sockets[manifestExecutionPublic]
			socket.receiver = grpctransport.NewManagedExecutionReceiver(socket.TLS, service, assignments, a.installed.Access.AuthorityID, decisions, tel.serverOptions()...)
		}
		process := &executionProcess{service: service, workers: fx.Hook{
			OnStart: func(ctx context.Context) error {
				if err := service.Start(ctx); err != nil {
					return err
				}
				started = true
				return nil
			},
			OnStop: func(ctx context.Context) error {
				if err := service.Stop(ctx); err != nil {
					return err
				}
				started = false
				return nil
			},
		}}
		if a.installed != nil {
			a.activation.workers = process
		}
		return process, nil
	})
	if a.installed != nil {
		return fx.Options(shared, fx.Invoke(func(*executionProcess) {}))
	}
	return fx.Options(shared, fx.Invoke(func(server *grpc.Server, process *executionProcess) {
		grpctransport.RegisterConfiguredExecution(server, process.service, func(actor identity.Actor) bool {
			_, ok := settings.Execution.WorkloadFor(actor)
			return ok
		})
	}))
}

func (a assembly) configuredExecution(targets executionTargets, result *execution.Config) (func() error, error) {
	settings := a.configured
	cfg, tel := settings.Execution, targets.Telemetry
	inboxIsRemote, remoteWorkspace := settings.ExecutionPeers.Inbox == config.PeerSplit, settings.ExecutionPeers.Workspace == config.PeerSplit
	var inboxConnection, workspaceConnection *grpc.ClientConn
	closeConnections := func() error {
		var err error
		if workspaceConnection != nil {
			err = workspaceConnection.Close()
		}
		if inboxConnection != nil {
			err = errors.Join(err, inboxConnection.Close())
		}
		return err
	}
	newInbox := func(actor identity.Actor, _ string) execution.Inbox { return inboxclient.Local(targets.Inbox, actor) }
	if inboxIsRemote {
		var err error
		inboxConnection, err = dialService(cfg.InboxAddress, tel.dialOptions()...)
		if err != nil {
			return nil, fmt.Errorf("dial inbox: %w", err)
		}
		client := inboxv1.NewInboxServiceClient(inboxConnection)
		newInbox = func(actor identity.Actor, token string) execution.Inbox {
			return grpctransport.NewInboxClient(client, actor, token)
		}
	}
	admitWorker := func(owner identity.Actor) (identity.Actor, string, error) {
		worker, _ := cfg.WorkloadFor(owner)
		actor, err := settings.Identity.AdmitWorkload(owner, worker.SubjectID)
		return actor, worker.Token, err
	}
	result.InboxFor = func(owner identity.Actor) execution.Inbox {
		actor, token, err := admitWorker(owner)
		if err != nil {
			return nil
		}
		return newInbox(actor, token)
	}
	workload := func(owner identity.Actor) (string, string, error) {
		actor, token, err := admitWorker(owner)
		return actor.SubjectID, token, err
	}
	runner := execution.ConfiguredWorkspaceRunner{ControlAddress: cfg.ControlAddress, Tracer: result.Tracer}
	if remoteWorkspace {
		var err error
		workspaceConnection, err = dialService(cfg.WorkspaceAddress, tel.dialOptions()...)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("dial workspace: %w", err), closeConnections())
		}
		runner.Workspace = grpctransport.ConfiguredWorkspaceClient{Client: workspacev1.NewWorkspaceServiceClient(workspaceConnection), Delegation: settings.WorkspaceDelegation, Workload: workload}
	} else {
		runner.Workspace = localWorkspaceCommands{service: targets.Workspace, workload: workload}
	}
	result.Runner = runner
	result.DecodeSignal, result.MaxConcurrent = execution.DecodeInboxSignal, cfg.MaxConcurrent
	return closeConnections, nil
}
