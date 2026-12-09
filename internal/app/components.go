package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
)

func configuredOptions(cfg Config) (fx.Option, error) {
	roles, err := selectedRoles(cfg.Role)
	if err != nil {
		return nil, err
	}
	settings, err := readSettings(cfg.ConfigFile)
	if err != nil {
		return nil, fmt.Errorf("read service configuration: %w", err)
	}
	if len(settings.Credentials) == 0 {
		return nil, errors.New("configured services require at least one credential")
	}
	secured, err := auth.NewCredentials(settings.Credentials)
	if err != nil {
		return nil, err
	}
	var delegation *auth.Delegation
	if (slices.Contains(roles, Workspace) || slices.Contains(roles, Execution)) && settings.WorkspaceDelegation != "" {
		delegation, err = auth.NewDelegation(settings.WorkspaceDelegation)
		if err != nil {
			return nil, err
		}
	}
	var commandDelegation *auth.Delegation
	if (slices.Contains(roles, Gateway) || slices.Contains(roles, Workspace)) && settings.CommandDelegation != "" {
		if settings.CommandDelegation == settings.WorkspaceDelegation {
			return nil, errors.New("approved command and Workspace delegation secrets must differ")
		}
		commandDelegation, err = auth.NewDelegation(settings.CommandDelegation)
		if err != nil {
			return nil, fmt.Errorf("approved command delegation: %w", err)
		}
	}
	modules := make(map[Role]fx.Option, len(componentRoles))
	if slices.Contains(roles, Gateway) && settings.Gateway != nil {
		modules[Gateway] = gatewayModule(settings, secured, commandDelegation)
	}
	if slices.Contains(roles, Workspace) && settings.Workspace != nil {
		modules[Workspace] = workspaceModule(settings, delegation, commandDelegation)
	}
	if slices.Contains(roles, Inbox) && settings.Inbox != nil {
		modules[Inbox] = inboxModule(settings)
	}
	if slices.Contains(roles, Execution) && settings.Execution != nil {
		modules[Execution] = executionModule(settings, delegation)
	}
	for _, role := range roles {
		if _, ok := modules[role]; !ok {
			return nil, fmt.Errorf("configured role %q requires its service section", role)
		}
	}
	base, err := options(cfg, modules)
	if err != nil {
		return nil, err
	}
	resources := &buildResources{}
	return fx.Options(
		base,
		fx.Supply(resources),
		fx.Supply(databaseStartupTimeout(10*time.Second)),
		fx.ErrorHook(resources),
		fx.Provide(newAppTelemetry),
		fx.Decorate(func(tel *telemetry) (*grpc.Server, error) {
			return configuredGRPC(cfg.Listen, settings.TLS, secured, tel.serverOptions()...)
		}),
		fx.Invoke(resources.useLifecycle, registerReadiness),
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

func gatewayModule(settings serviceSettings, secured *auth.Credentials, delegation *auth.Delegation) fx.Option {
	cfg := settings.Gateway
	return fx.Module("gateway",
		fx.Provide(func(lifecycle fx.Lifecycle, resources *buildResources, timeout databaseStartupTimeout) (*gateway.Service, error) {
			ctx, cancel := timeout.context()
			defer cancel()
			store, err := settings.openGatewayStore(ctx)
			if err != nil {
				return nil, fmt.Errorf("open Gateway database: %w", err)
			}
			resources.own(lifecycle, func(context.Context) error { return store.Close() })
			return gateway.NewService(store, func(actor identity.Actor) bool {
				for _, operator := range cfg.Operators {
					if actor == operator {
						return true
					}
				}
				return false
			}), nil
		}),
		fx.Provide(func(in commandRouterInputs) (*commandRouter, error) {
			return newCommandRouter(in, cfg, delegation)
		}),
		fx.Provide(newGatewayProtocols),
		fx.Invoke(func(server *grpc.Server, service *gateway.Service, commands *commandRouter, protocols gatewayProtocols) {
			gatewayv1.RegisterGatewayServiceServer(server, &gatewayRPC{svc: service, commands: commands, mcp: protocols.mcp})
		}),
		fx.Provide(func(shutdown fx.Shutdowner, service *gateway.Service, commands *commandRouter, protocols gatewayProtocols) (*gatewayHTTP, error) {
			return newGatewayHTTP(shutdown, cfg, settings.TLS, service, secured, commands, protocols)
		}),
	)
}

type gatewayProtocols struct {
	mcp mcphttp.Adapter
	tel *gatewayTelemetry
}

func newGatewayProtocols(t *telemetry) (gatewayProtocols, error) {
	observations, err := newGatewayTelemetry(t)
	if err != nil {
		return gatewayProtocols{}, err
	}
	return gatewayProtocols{mcp: mcphttp.NewAdapter(observations.upstreamTransport("mcp")), tel: observations}, nil
}

type gatewayHTTP struct {
	fx.Hook
	address net.Addr
}

func newGatewayHTTP(shutdown fx.Shutdowner, cfg *gatewaySettings, files tlsFiles, service *gateway.Service, secured *auth.Credentials, commands *commandRouter, protocols gatewayProtocols) (*gatewayHTTP, error) {
	if cfg.HTTPListen == "" {
		if len(cfg.MCP)+len(cfg.A2A)+len(cfg.A2ACards) != 0 || cfg.A2APush != nil {
			return nil, errors.New("protocol paths require gateway.http_listen")
		}
		return nil, nil
	}
	secure := files.Cert != "" && files.Key != ""
	if !secure && !loopback(cfg.HTTPListen) {
		return nil, errors.New("non-loopback Gateway HTTP listener requires TLS")
	}
	routes := make(map[string]http.Handler, len(cfg.MCP)+len(cfg.A2A))
	for path, id := range cfg.MCP {
		handler, err := protocols.mcp.NewHandler(service, id, auth.Principal, commands)
		if err != nil {
			return nil, err
		}
		if path == "" || path[0] != '/' {
			return nil, fmt.Errorf("invalid MCP path %q", path)
		}
		routes[path] = protocols.tel.handler("mcp", secured.HTTP(handler))
	}
	a2aTransport := protocols.tel.upstreamTransport("a2a")
	var relay *a2ahttp.PushRelay
	if cfg.A2APush != nil {
		var err error
		relay, err = a2ahttp.NewPushRelay(service, *cfg.A2APush, a2aTransport)
		if err != nil {
			return nil, err
		}
		if routes[relay.Path()] != nil {
			return nil, errors.New("duplicate A2A callback path")
		}
		routes[relay.Path()] = relay
	}
	for path, id := range cfg.A2A {
		if path == "" || path[0] != '/' || routes[path] != nil {
			return nil, fmt.Errorf("invalid or duplicate A2A path %q", path)
		}
		var handler http.Handler
		var err error
		if relay != nil {
			handler, err = relay.Handler(id, auth.Principal)
		} else {
			handler, err = a2ahttp.NewHandlerWithTransport(service, id, auth.Principal, a2aTransport)
		}
		if err != nil {
			return nil, err
		}
		routes[path] = protocols.tel.handler("a2a", secured.HTTP(handler))
	}
	server := &http.Server{ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handler := routes[r.URL.Path]; handler != nil {
			handler.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	})}
	bound := new(gatewayHTTP)
	bound.Hook = fx.Hook{
		OnStart: func(ctx context.Context) error {
			for _, card := range cfg.A2ACards {
				if err := service.RegisterA2ACard(ctx, card, a2aTransport); err != nil {
					return fmt.Errorf("register A2A Agent Card %q: %w", card.UpstreamID, err)
				}
			}
			var listen net.ListenConfig
			listener, err := listen.Listen(ctx, "tcp", cfg.HTTPListen)
			if err != nil {
				return err
			}
			bound.address = listener.Addr()
			go func() {
				var err error
				if secure {
					err = server.ServeTLS(listener, files.Cert, files.Key)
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

func workspaceModule(settings serviceSettings, delegation, commandDelegation *auth.Delegation) fx.Option {
	cfg := settings.Workspace
	return fx.Module("workspace",
		fx.Provide(func(lifecycle fx.Lifecycle, resources *buildResources, timeout databaseStartupTimeout) (*workspace.Service, *workspaceCommands, error) {
			name, provider, err := cfg.provider()
			if err != nil {
				return nil, nil, err
			}
			ttl, err := parseConfiguredDuration(cfg.DefaultTTL, 15*time.Minute)
			if err != nil {
				return nil, nil, err
			}
			maxTTL, err := parseConfiguredDuration(cfg.MaxTTL, time.Hour)
			if err != nil {
				return nil, nil, err
			}
			ctx, cancel := timeout.context()
			defer cancel()
			store, err := settings.openWorkspaceStore(ctx)
			if err != nil {
				return nil, nil, fmt.Errorf("open Workspace database: %w", err)
			}
			service, err := workspace.NewService(store, provider, workspace.Config{DefaultImage: cfg.DefaultImage, AllowedImages: cfg.AllowedImages, DefaultTTL: ttl, MaxTTL: maxTTL})
			if err != nil {
				return nil, nil, errors.Join(err, store.Close())
			}
			commands, err := newWorkspaceCommands(service, cfg.Commands, commandDelegation)
			if err == nil {
				// Invalid local policy must not pin a previously unused store.
				if pinErr := store.SetProvider(ctx, name); pinErr != nil {
					err = fmt.Errorf("pin Workspace provider: %w", pinErr)
				}
			}
			if err != nil {
				service.StopObservers()
				return nil, nil, errors.Join(err, store.Close())
			}
			resources.own(lifecycle, func(context.Context) error {
				service.StopObservers()
				return store.Close()
			})
			return service, commands, nil
		}),
		fx.Invoke(func(server *grpc.Server, service *workspace.Service, commands *workspaceCommands) {
			workspacev1.RegisterWorkspaceServiceServer(server, &workspaceRPC{svc: service, delegation: delegation})
			if len(cfg.Commands) != 0 {
				workspacev1.RegisterApprovedCommandServiceServer(server, commands)
			}
		}),
	)
}

func inboxModule(settings serviceSettings) fx.Option {
	return fx.Module("inbox",
		fx.Provide(func(lifecycle fx.Lifecycle, resources *buildResources, timeout databaseStartupTimeout) (*inbox.Service, error) {
			lease, err := parseConfiguredDuration(settings.Inbox.LeaseDuration, 30*time.Second)
			if err != nil {
				return nil, err
			}
			ctx, cancel := timeout.context()
			defer cancel()
			store, err := settings.openInboxStore(ctx)
			if err != nil {
				return nil, fmt.Errorf("open Inbox database: %w", err)
			}
			service, err := inbox.NewService(store, lease)
			if err != nil {
				return nil, errors.Join(err, store.Close())
			}
			resources.own(lifecycle, func(context.Context) error { return store.Close() })
			return service, nil
		}),
		fx.Invoke(func(server *grpc.Server, service *inbox.Service) {
			inboxv1.RegisterInboxServiceServer(server, &inboxRPC{svc: service})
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
	service         *execution.Service
	workers         fx.Hook
	remoteWorkspace bool
}

func executionModule(settings serviceSettings, delegation *auth.Delegation) fx.Option {
	return fx.Module("execution",
		fx.Provide(func(targets executionTargets, timeout databaseStartupTimeout) (*executionProcess, error) {
			cfg := settings.Execution
			tel := targets.Telemetry
			inboxIsRemote, remoteWorkspace := targets.Inbox == nil, targets.Workspace == nil
			if err := cfg.validateWorkloads(inboxIsRemote || remoteWorkspace); err != nil {
				return nil, err
			}
			if remoteWorkspace && delegation == nil {
				return nil, errors.New("remote Workspace requires Execution delegation")
			}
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
			runner := programRunner{local: targets.Workspace, delegation: delegation, config: cfg, tracer: tracer}
			if !inboxIsRemote {
				inboxFor = func(actor identity.Actor) execution.Inbox {
					if worker, ok := cfg.workloadFor(actor); ok {
						return localInbox{svc: targets.Inbox, actor: identity.Actor{Namespace: actor.Namespace, Principal: identity.Principal{SubjectID: worker.SubjectID, Kind: identity.Workload}}}
					}
					return nil
				}
			} else {
				var err error
				inboxConnection, err = dialService(cfg.InboxAddress, tel.dialOptions()...)
				if err != nil {
					return nil, fmt.Errorf("dial inbox: %w", err)
				}
				client := inboxv1.NewInboxServiceClient(inboxConnection)
				inboxFor = func(actor identity.Actor) execution.Inbox {
					if worker, ok := cfg.workloadFor(actor); ok {
						return remoteInbox{client: client, token: worker.Token, expected: identity.Actor{Namespace: actor.Namespace, Principal: identity.Principal{SubjectID: worker.SubjectID, Kind: identity.Workload}}}
					}
					return nil
				}
			}
			if remoteWorkspace {
				var err error
				workspaceConnection, err = dialService(cfg.WorkspaceAddress, tel.dialOptions()...)
				if err != nil {
					return nil, errors.Join(fmt.Errorf("dial workspace: %w", err), closeConnections())
				}
				runner.remote = workspacev1.NewWorkspaceServiceClient(workspaceConnection)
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
			return &executionProcess{service: service, remoteWorkspace: remoteWorkspace, workers: fx.Hook{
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
			executionv1.RegisterExecutionServiceServer(server, &executionRPC{svc: process.service, config: settings.Execution, remoteWorkspace: process.remoteWorkspace})
		}),
	)
}

type programRunner struct {
	local      *workspace.Service
	remote     workspacev1.WorkspaceServiceClient
	delegation *auth.Delegation
	config     *executionSettings
	tracer     trace.Tracer
}

func (r programRunner) Run(ctx context.Context, input execution.AttemptInput) (execution.Outcome, error) {
	environment := map[string]string{
		"AGENT_BOARD_RUN_ID":            input.Run.ID,
		"AGENT_BOARD_ATTEMPT_ID":        input.Attempt.ID,
		"AGENT_BOARD_EXECUTION_ADDRESS": r.config.ControlAddress,
	}
	if r.tracer != nil {
		var span trace.Span
		ctx, span = r.tracer.Start(ctx, "execution.program.run", trace.WithAttributes(
			attribute.String("agent_board.run.id", input.Run.ID),
			attribute.String("agent_board.attempt.id", input.Attempt.ID),
		))
		defer span.End()
		propagation.TraceContext{}.Inject(ctx, commandTraceEnv(environment))
	}
	if r.local != nil {
		result, err := r.local.Run(ctx, input.Run.Owner, input.Spec.WorkspaceID, workspace.Command{AttemptID: input.Attempt.ID, Argv: input.Spec.Argv, Env: environment})
		return execution.Outcome{ExitCode: result.ExitCode}, err
	}
	ctx, err := r.attemptContext(ctx, input.Run.Owner, input.Spec.WorkspaceID, input.Attempt.ID, false)
	if err != nil {
		return execution.Outcome{}, err
	}
	result, err := r.remote.RunCommand(ctx, &workspacev1.RunCommandRequest{WorkspaceId: input.Spec.WorkspaceID, AttemptId: input.Attempt.ID, Argv: input.Spec.Argv, Env: environment})
	if err != nil {
		return execution.Outcome{}, err
	}
	return execution.Outcome{ExitCode: int(result.GetExitCode())}, nil
}

func (r programRunner) StopAttempt(ctx context.Context, owner identity.Actor, workspaceID, attemptID string) (bool, error) {
	if r.local != nil {
		return r.local.StopAttempt(ctx, owner, workspaceID, attemptID)
	}
	ctx, err := r.attemptContext(ctx, owner, workspaceID, attemptID, true)
	if err != nil {
		return false, err
	}
	result, err := r.remote.StopAttemptCommand(ctx, &workspacev1.StopAttemptCommandRequest{WorkspaceId: workspaceID, AttemptId: attemptID})
	return result.GetConfirmed(), err
}

func (r programRunner) attemptContext(ctx context.Context, owner identity.Actor, workspaceID, attemptID string, stop bool) (context.Context, error) {
	worker, ok := r.config.workloadFor(owner)
	if !ok {
		return nil, errors.New("no Execution workload configured for Run owner")
	}
	token, err := r.delegation.IssueAttempt(owner, worker.SubjectID, workspaceID, attemptID, stop, time.Now())
	if err != nil {
		return nil, err
	}
	return metadata.AppendToOutgoingContext(outgoingCredential(ctx, worker.Token), delegationHeader, token), nil
}
