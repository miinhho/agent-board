package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/miinhho/agent-board/internal/execution/inboxclient"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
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
	programs, err := compileRuntimePrograms(context.Background(), settings.runtimes, len(settings.remoteCommands))
	if err != nil {
		return nil, err
	}
	return resolvedOptions(cfg, settings, programs)
}

func resolvedOptions(cfg Config, settings resolvedSettings, programs runtimePrograms) (fx.Option, error) {
	if settings.gatewayAdmission != nil {
		if len(settings.roles) != 1 || settings.roles[0] != Gateway || settings.Gateway == nil ||
			settings.gatewayAdmission.authority == "" || settings.gatewayAdmission.source == nil || settings.gatewayAdmission.caller == nil {
			return nil, errors.Join(errors.New("direct admission requires Gateway-only settings and an Access authority"), programs.close(context.Background()))
		}
		if settings.Gateway.A2APush != nil || len(settings.Gateway.Commands) != 0 || len(settings.Gateway.RegisteredRuntimes) != 0 ||
			len(settings.remoteCommands) != 0 || len(programs) != 0 {
			return nil, errors.Join(errors.New("direct Gateway admission does not support push or command delegation"), programs.close(context.Background()))
		}
	}
	modules := make(map[Role]fx.Option, len(settings.roles))
	if settings.serves(Gateway) {
		modules[Gateway] = gatewayModule(settings, programs)
	}
	if settings.serves(Workspace) {
		modules[Workspace] = workspaceModule(settings)
	}
	if settings.serves(Inbox) {
		modules[Inbox] = inboxModule(settings)
	}
	if settings.serves(Execution) {
		modules[Execution] = executionModule(settings)
	}
	base, err := options(cfg, modules)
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
				return roleGRPC(settings.tlsConfig, append(tel.serverOptions(), grpc.ChainUnaryInterceptor(unary), grpc.ChainStreamInterceptor(stream))...)
			}
			return configuredGRPC(settings.tlsConfig, settings.credentials, settings.identity, tel.serverOptions()...)
		}),
		fx.Invoke(resources.useLifecycle, registerReadiness, func(server *grpc.Server) {
			accessv1.RegisterAccessServiceServer(server, accessRPC{policy: settings.identity, admission: settings.gatewayAdmission})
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

func gatewayModule(settings resolvedSettings, programs runtimePrograms) fx.Option {
	return fx.Module("gateway",
		fx.Provide(func(lc fx.Lifecycle) runtimePrograms {
			if len(settings.runtimes) != 0 {
				lc.Append(fx.Hook{OnStop: programs.close})
			}
			return programs
		}),
		fx.Provide(func(lifecycle fx.Lifecycle, resources *buildResources, timeout databaseStartupTimeout, _ runtimePrograms) (*gateway.Service, error) {
			ctx, cancel := timeout.context()
			defer cancel()
			store, err := settings.openGatewayStore(ctx)
			if err != nil {
				return nil, fmt.Errorf("open Gateway database: %w", err)
			}
			resources.own(lifecycle, func(context.Context) error { return store.Close() })
			if settings.gatewayAdmission != nil {
				return gateway.NewService(store, rpcauth.IsOperator), nil
			}
			return gateway.NewService(store, func(_ context.Context, actor identity.Actor) bool {
				return settings.identity.IsOperator(actor)
			}), nil
		}),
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
			_, err := settings.identity.Admit(actor.Namespace, actor.Principal)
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
	server := gatewayHTTPServer(settings.tlsConfig, handler)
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

func workspaceModule(settings resolvedSettings) fx.Option {
	cfg := settings.Workspace
	return fx.Module("workspace",
		fx.Provide(func(lifecycle fx.Lifecycle, resources *buildResources, timeout databaseStartupTimeout) (*workspace.Service, *workspaceCommands, error) {
			provider, err := opensandbox.New(settings.workspaceProvider)
			if err != nil {
				return nil, nil, err
			}
			ctx, cancel := timeout.context()
			defer cancel()
			store, err := settings.openWorkspaceStore(ctx)
			if err != nil {
				return nil, nil, fmt.Errorf("open Workspace database: %w", err)
			}
			service, err := workspace.NewService(store, provider, settings.workspaceConfig)
			if err != nil {
				return nil, nil, errors.Join(err, store.Close())
			}
			commands := &workspaceCommands{
				svc: service, delegation: settings.commandDelegation, policy: settings.identity, commands: settings.workspaceCommands,
			}
			err = store.SetProvider(ctx, workspaceProviderName)
			if err != nil {
				service.StopObservers()
				return nil, nil, errors.Join(fmt.Errorf("pin Workspace provider: %w", err), store.Close())
			}
			resources.own(lifecycle, func(context.Context) error {
				service.StopObservers()
				return store.Close()
			})
			return service, commands, nil
		}),
		fx.Invoke(func(server *grpc.Server, service *workspace.Service, commands *workspaceCommands) {
			workspacev1.RegisterWorkspaceServiceServer(server, grpctransport.NewWorkspaceServer(service, settings.workspaceDelegation, settings.identity))
			if len(cfg.Commands) != 0 {
				workspacev1.RegisterApprovedCommandServiceServer(server, commands)
			}
		}),
	)
}

func inboxModule(settings resolvedSettings) fx.Option {
	return fx.Module("inbox",
		fx.Provide(func(lifecycle fx.Lifecycle, resources *buildResources, timeout databaseStartupTimeout) (*inbox.Service, error) {
			ctx, cancel := timeout.context()
			defer cancel()
			store, err := settings.openInboxStore(ctx)
			if err != nil {
				return nil, fmt.Errorf("open Inbox database: %w", err)
			}
			service, err := inbox.NewService(store, settings.inboxLease, settings.identity)
			if err != nil {
				return nil, errors.Join(err, store.Close())
			}
			resources.own(lifecycle, func(context.Context) error { return store.Close() })
			return service, nil
		}),
		fx.Invoke(func(server *grpc.Server, service *inbox.Service) {
			inboxv1.RegisterInboxServiceServer(server, grpctransport.NewConfiguredInbox(service))
		}),
	)
}

type executionTargets struct {
	fx.In
	Lifecycle fx.Lifecycle
	Inbox     *inbox.Service `optional:"true"`
	Resources *buildResources
	Telemetry *telemetry
	Workspace *workspace.Service `optional:"true"`
}

type executionProcess struct {
	service *execution.Service
	workers fx.Hook
}

func executionModule(settings resolvedSettings) fx.Option {
	return fx.Module("execution",
		fx.Provide(func(targets executionTargets, timeout databaseStartupTimeout) (*executionProcess, error) {
			cfg := settings.Execution
			tel := targets.Telemetry
			inboxIsRemote, remoteWorkspace := targets.Inbox == nil, targets.Workspace == nil
			var inboxFor func(identity.Actor) execution.Inbox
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
			tracer := tel.programTracer()
			observeSignal, err := tel.signalObserver()
			if err != nil {
				return nil, err
			}
			workload := func(owner identity.Actor) (string, string, error) {
				worker, _ := cfg.workloadFor(owner)
				_, err := admittedWorker(settings.identity, owner, worker)
				return worker.SubjectID, worker.Token, err
			}
			runner := execution.ConfiguredWorkspaceRunner{ControlAddress: cfg.ControlAddress, Tracer: tracer}
			if !inboxIsRemote {
				inboxFor = func(actor identity.Actor) execution.Inbox {
					worker, _ := cfg.workloadFor(actor)
					principal, err := admittedWorker(settings.identity, actor, worker)
					if err != nil {
						return nil
					}
					return inboxclient.Local(targets.Inbox, principal)
				}
			} else {
				var err error
				inboxConnection, err = dialService(cfg.InboxAddress, tel.dialOptions()...)
				if err != nil {
					return nil, fmt.Errorf("dial inbox: %w", err)
				}
				client := inboxv1.NewInboxServiceClient(inboxConnection)
				inboxFor = func(actor identity.Actor) execution.Inbox {
					worker, _ := cfg.workloadFor(actor)
					principal, err := admittedWorker(settings.identity, actor, worker)
					if err != nil {
						return nil
					}
					return grpctransport.NewInboxClient(client, principal, worker.Token)
				}
			}
			if remoteWorkspace {
				var err error
				workspaceConnection, err = dialService(cfg.WorkspaceAddress, tel.dialOptions()...)
				if err != nil {
					return nil, errors.Join(fmt.Errorf("dial workspace: %w", err), closeConnections())
				}
				runner.Workspace = grpctransport.ConfiguredWorkspaceClient{Client: workspacev1.NewWorkspaceServiceClient(workspaceConnection), Delegation: settings.workspaceDelegation, Workload: workload}
			} else {
				runner.Workspace = localWorkspaceCommands{service: targets.Workspace, workload: workload}
			}
			ctx, cancel := timeout.context()
			defer cancel()
			service, err := settings.openExecutionService(ctx, execution.Config{
				Runner: runner, InboxFor: inboxFor, DecodeSignal: decodeSignal, MaxConcurrent: cfg.MaxConcurrent,
				Tracer: tracer, ObserveSignal: observeSignal,
			})
			if err != nil {
				return nil, errors.Join(fmt.Errorf("open Execution database: %w", err), closeConnections())
			}
			started := false
			targets.Resources.own(targets.Lifecycle, func(context.Context) error {
				// A Stop timeout does not make the store safe to close.
				if started {
					return nil
				}
				return errors.Join(service.Close(), closeConnections())
			})
			return &executionProcess{service: service, workers: fx.Hook{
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
			}}, nil
		}),
		fx.Invoke(func(server *grpc.Server, process *executionProcess) {
			grpctransport.RegisterConfiguredExecution(server, process.service, func(actor identity.Actor) bool {
				_, ok := settings.Execution.workloadFor(actor)
				return ok
			})
		}),
	)
}
