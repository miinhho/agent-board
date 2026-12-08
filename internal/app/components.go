package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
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
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
)

func configuredOptions(cfg Config) (fx.Option, error) {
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
	tel, err := startTelemetry()
	if err != nil {
		return nil, err
	}
	installed := false
	defer func() {
		if !installed && tel != nil {
			if err := tel.stop(context.Background()); err != nil {
				slog.Error("stopping telemetry", "error", err)
			}
		}
	}()
	server, err := configuredGRPC(cfg.Listen, settings.TLS, secured, tel.serverOptions()...)
	if err != nil {
		return nil, err
	}
	var delegation *auth.Delegation
	if (cfg.Role == All || cfg.Role == Workspace || cfg.Role == Execution) && settings.WorkspaceDelegation != "" {
		delegation, err = auth.NewDelegation(settings.WorkspaceDelegation)
		if err != nil {
			return nil, err
		}
	}
	modules := make(map[Role]fx.Option, len(componentRoles))
	if (cfg.Role == All || cfg.Role == Gateway) && settings.Gateway != nil {
		modules[Gateway] = gatewayModule(settings, secured)
	}
	if (cfg.Role == All || cfg.Role == Workspace) && settings.Workspace != nil {
		modules[Workspace] = workspaceModule(settings, delegation)
	}
	if (cfg.Role == All || cfg.Role == Inbox) && settings.Inbox != nil {
		modules[Inbox] = inboxModule(settings)
	}
	if (cfg.Role == All || cfg.Role == Execution) && settings.Execution != nil {
		modules[Execution] = executionModule(cfg.Role, settings, delegation, tel)
	}
	if cfg.Role == All && len(modules) != len(componentRoles) {
		return nil, errors.New("configured all role requires gateway, workspace, inbox and execution sections")
	}
	base, err := options(cfg, modules)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(settings.DataDir, 0o700); err != nil {
		return nil, err
	}
	installed = true
	return fx.Options(tel.module(), base, fx.Replace(server), fx.Invoke(registerReadiness)), nil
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

func gatewayModule(settings serviceSettings, secured *auth.Credentials) fx.Option {
	cfg := settings.Gateway
	return fx.Module("gateway",
		fx.Provide(func(lifecycle fx.Lifecycle) (*gateway.Service, error) {
			store, err := gateway.OpenSQLite(context.Background(), settings.database("gateway"))
			if err != nil {
				return nil, err
			}
			lifecycle.Append(fx.Hook{OnStop: func(context.Context) error { return store.Close() }})
			return gateway.NewService(store, func(actor identity.Principal) bool {
				for _, operator := range cfg.Operators {
					if actor == operator {
						return true
					}
				}
				return false
			}), nil
		}),
		fx.Invoke(func(server *grpc.Server, service *gateway.Service) {
			gatewayv1.RegisterGatewayServiceServer(server, &gatewayRPC{svc: service})
		}),
		fx.Provide(func(shutdown fx.Shutdowner, service *gateway.Service) (*gatewayHTTP, error) {
			return newGatewayHTTP(shutdown, cfg, settings.TLS, service, secured)
		}),
	)
}

type gatewayHTTP struct{ fx.Hook }

func newGatewayHTTP(shutdown fx.Shutdowner, cfg *gatewaySettings, files tlsFiles, service *gateway.Service, secured *auth.Credentials) (*gatewayHTTP, error) {
	if cfg.HTTPListen == "" {
		if len(cfg.MCP)+len(cfg.A2A) != 0 {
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
		handler, err := mcphttp.NewHandler(service, id, auth.Principal)
		if err != nil {
			return nil, err
		}
		if path == "" || path[0] != '/' {
			return nil, fmt.Errorf("invalid MCP path %q", path)
		}
		routes[path] = secured.HTTP(handler)
	}
	forwarder := a2ahttp.NewForwarder(service)
	for path, id := range cfg.A2A {
		if path == "" || path[0] != '/' || routes[path] != nil {
			return nil, fmt.Errorf("invalid or duplicate A2A path %q", path)
		}
		handler, err := a2ahttp.NewHandler(service, id, auth.Principal, forwarder)
		if err != nil {
			return nil, err
		}
		routes[path] = secured.HTTP(handler)
	}
	server := &http.Server{ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handler := routes[r.URL.Path]; handler != nil {
			handler.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	})}
	return &gatewayHTTP{fx.Hook{
		OnStart: func(ctx context.Context) error {
			var listen net.ListenConfig
			listener, err := listen.Listen(ctx, "tcp", cfg.HTTPListen)
			if err != nil {
				return err
			}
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
	}}, nil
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

func workspaceModule(settings serviceSettings, delegation *auth.Delegation) fx.Option {
	cfg := settings.Workspace
	return fx.Module("workspace",
		fx.Provide(func(lifecycle fx.Lifecycle) (*workspace.Service, error) {
			provider, err := opensandbox.New(opensandbox.Config{URL: cfg.URL, APIKey: cfg.APIKey})
			if err != nil {
				return nil, err
			}
			ttl, err := parseConfiguredDuration(cfg.DefaultTTL, 15*time.Minute)
			if err != nil {
				return nil, err
			}
			maxTTL, err := parseConfiguredDuration(cfg.MaxTTL, time.Hour)
			if err != nil {
				return nil, err
			}
			store, err := workspace.OpenSQLite(context.Background(), settings.database("workspace"))
			if err != nil {
				return nil, err
			}
			service, err := workspace.NewService(store, provider, workspace.Config{DefaultImage: cfg.DefaultImage, AllowedImages: cfg.AllowedImages, DefaultTTL: ttl, MaxTTL: maxTTL})
			if err != nil {
				return nil, errors.Join(err, store.Close())
			}
			lifecycle.Append(fx.Hook{OnStop: func(context.Context) error { return store.Close() }})
			return service, nil
		}),
		fx.Invoke(func(server *grpc.Server, service *workspace.Service) {
			workspacev1.RegisterWorkspaceServiceServer(server, &workspaceRPC{svc: service, delegation: delegation})
		}),
	)
}

func inboxModule(settings serviceSettings) fx.Option {
	return fx.Module("inbox",
		fx.Provide(func(lifecycle fx.Lifecycle) (*inbox.Service, error) {
			lease, err := parseConfiguredDuration(settings.Inbox.LeaseDuration, 30*time.Second)
			if err != nil {
				return nil, err
			}
			store, err := inbox.OpenSQLite(context.Background(), settings.database("inbox"))
			if err != nil {
				return nil, err
			}
			service, err := inbox.NewService(store, lease)
			if err != nil {
				return nil, errors.Join(err, store.Close())
			}
			lifecycle.Append(fx.Hook{OnStop: func(context.Context) error { return store.Close() }})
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
	Inbox     *inbox.Service     `optional:"true"`
	Workspace *workspace.Service `optional:"true"`
}

type executionProcess struct {
	service *execution.Service
	workers fx.Hook
}

func executionModule(role Role, settings serviceSettings, delegation *auth.Delegation, tel *telemetry) fx.Option {
	return fx.Module("execution",
		fx.Provide(func(targets executionTargets) (*executionProcess, error) {
			cfg := settings.Execution
			if err := cfg.validateWorkloads(role != All); err != nil {
				return nil, err
			}
			var inboxFor func(identity.Principal) execution.Inbox
			var closeConnections func() error
			runner := programRunner{local: targets.Workspace, delegation: delegation, config: cfg}
			if role == All {
				inboxFor = func(actor identity.Principal) execution.Inbox {
					if worker, ok := cfg.workloadFor(actor); ok {
						return localInbox{svc: targets.Inbox, actor: identity.Principal{TenantID: actor.TenantID, SubjectID: worker.SubjectID, Kind: identity.Workload}}
					}
					return nil
				}
			} else {
				if delegation == nil {
					return nil, errors.New("split Execution requires Workspace delegation")
				}
				inboxConnection, err := dialService(cfg.InboxAddress, tel.dialOptions()...)
				if err != nil {
					return nil, fmt.Errorf("dial inbox: %w", err)
				}
				workspaceConnection, err := dialService(cfg.WorkspaceAddress, tel.dialOptions()...)
				if err != nil {
					return nil, errors.Join(fmt.Errorf("dial workspace: %w", err), inboxConnection.Close())
				}
				client := inboxv1.NewInboxServiceClient(inboxConnection)
				inboxFor = func(actor identity.Principal) execution.Inbox {
					if worker, ok := cfg.workloadFor(actor); ok {
						return remoteInbox{client: client, token: worker.Token, expected: identity.Principal{
							TenantID: actor.TenantID, SubjectID: worker.SubjectID, Kind: identity.Workload,
						}}
					}
					return nil
				}
				runner.remote = workspacev1.NewWorkspaceServiceClient(workspaceConnection)
				closeConnections = func() error { return errors.Join(inboxConnection.Close(), workspaceConnection.Close()) }
			}
			service, err := execution.Open(context.Background(), execution.Config{
				Path: settings.database("execution"), Runner: runner, InboxFor: inboxFor, DecodeSignal: decodeSignal, MaxConcurrent: cfg.MaxConcurrent,
			})
			if err != nil {
				if closeConnections != nil {
					err = errors.Join(err, closeConnections())
				}
				return nil, err
			}
			started := false
			targets.Lifecycle.Append(fx.Hook{OnStop: func(context.Context) error {
				// A Stop timeout does not make the store safe to close.
				if started {
					return nil
				}
				if closeConnections == nil {
					return service.Close()
				}
				return errors.Join(service.Close(), closeConnections())
			}})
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
			executionv1.RegisterExecutionServiceServer(server, &executionRPC{svc: process.service, config: settings.Execution, split: role != All})
		}),
	)
}

type programRunner struct {
	local      *workspace.Service
	remote     workspacev1.WorkspaceServiceClient
	delegation *auth.Delegation
	config     *executionSettings
}

func (r programRunner) Run(ctx context.Context, input execution.AttemptInput) (execution.Outcome, error) {
	environment := map[string]string{
		"AGENT_BOARD_RUN_ID":            input.Run.ID,
		"AGENT_BOARD_ATTEMPT_ID":        input.Attempt.ID,
		"AGENT_BOARD_EXECUTION_ADDRESS": r.config.ControlAddress,
	}
	if r.local != nil {
		result, err := r.local.Run(ctx, input.Run.Owner, input.Spec.WorkspaceID, workspace.Command{Argv: input.Spec.Argv, Env: environment})
		return execution.Outcome{ExitCode: result.ExitCode}, err
	}
	worker, ok := r.config.workloadFor(input.Run.Owner)
	if !ok {
		return execution.Outcome{}, errors.New("no Execution workload configured for Run owner")
	}
	token, err := r.delegation.Issue(input.Run.Owner, worker.SubjectID, input.Spec.WorkspaceID, time.Now())
	if err != nil {
		return execution.Outcome{}, err
	}
	ctx = metadata.AppendToOutgoingContext(outgoingCredential(ctx, worker.Token), delegationHeader, token)
	result, err := r.remote.RunCommand(ctx, &workspacev1.RunCommandRequest{WorkspaceId: input.Spec.WorkspaceID, Argv: input.Spec.Argv, Env: environment})
	if err != nil {
		return execution.Outcome{}, err
	}
	return execution.Outcome{ExitCode: int(result.GetExitCode())}, nil
}
