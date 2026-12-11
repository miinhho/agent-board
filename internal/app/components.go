package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	httptransport "github.com/miinhho/agent-board/internal/transport/http"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/directhttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
	"google.golang.org/grpc"
)

func (a assembly) gatewayModule() fx.Option {
	settings := a.configured
	shared := fx.Provide(func(in struct {
		fx.In
		RoleResources
		Commands *gateway.CommandRouter
	}) (*gateway.Service, error) {
		ctx, cancel := a.opening(in.Timeout)
		defer cancel()
		db, err := a.database(Gateway)
		if err != nil {
			return nil, err
		}
		var approvals gateway.CommandApproval
		operator := gateway.OperatorPolicy(rpcauth.IsOperator)
		if a.managed != nil {
			approvals = in.Commands.Approves
		} else {
			operator = func(_ context.Context, actor identity.Actor) bool { return settings.Identity.IsOperator(actor) }
		}
		service, store, err := buildGateway(ctx, db, operator, approvals)
		if err != nil {
			return nil, err
		}
		in.Resources.own(in.Lifecycle, func(context.Context) error { return store.Close() })
		return service, nil
	})
	programs := fx.Supply(a.programs)
	if a.managed != nil {
		return fx.Options(shared, programs,
			fx.Provide(func(in struct {
				fx.In
				Commands *workspace.ApprovedCommands `optional:"true"`
				Programs runtimePrograms
			}) *gateway.CommandRouter {
				return newInstalledCommandRouter(in.Commands, a.plan.WorkspaceCommands, a.managed.Gateway.WorkspaceBindings, in.Programs)
			}),
			fx.Invoke(func(service *gateway.Service, commands *gateway.CommandRouter, tel *telemetry, peers installedPeers) error {
				return a.mountGateway(service, commands, tel, peers)
			}),
		)
	}
	return fx.Options(shared, programs,
		fx.Provide(func(in commandRouterInputs, programs runtimePrograms) (*gateway.CommandRouter, error) {
			return newCommandRouter(in, settings, programs)
		}),
		fx.Provide(newGatewayProtocols, newGatewayDirectTransport, newCardDiscoveryTransport),
		fx.Invoke(func(server *grpc.Server, service *gateway.Service, commands *gateway.CommandRouter, protocols httptransport.GatewayProtocols, discovery cardDiscoveryTransport) {
			cards := gateway.NewCardRegistrar(service, a.plan.GatewayRoutes.A2ACardTargets, discovery.Transport)
			gatewayv1.RegisterGatewayServiceServer(server, grpctransport.NewGatewayServer(service, commands, protocols.MCP, cards))
		}),
		fx.Provide(func(shutdown fx.Shutdowner, service *gateway.Service, commands *gateway.CommandRouter, protocols httptransport.GatewayProtocols) (*gatewayHTTP, error) {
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

func newGatewayDirectTransport(lifecycle fx.Lifecycle, resources *buildResources) gatewayDirectTransport {
	tr := directhttp.NewTransport()
	resources.own(lifecycle, func(context.Context) error { tr.CloseIdleConnections(); return nil })
	return gatewayDirectTransport{tr}
}

func (a assembly) workspaceModule() fx.Option {
	shared := fx.Provide(func(in struct {
		fx.In
		RoleResources
		Peers installedPeers `optional:"true"`
	}) (*workspace.Service, *workspace.ApprovedCommands, managedWorkspace, error) {
		ctx, cancel := a.opening(in.Timeout)
		defer cancel()
		db, err := a.database(Workspace)
		if err != nil {
			return nil, nil, managedWorkspace{}, err
		}
		plan := a.plan
		base, managed, store, err := buildWorkspace(ctx, db, plan.WorkspaceProvider, plan.WorkspaceConfig, plan.WorkspaceLimits)
		if err != nil {
			return nil, nil, managedWorkspace{}, err
		}
		stopObservers := sync.OnceFunc(base.StopObservers)
		in.Resources.own(in.Lifecycle, func(context.Context) error {
			stopObservers()
			return store.Close()
		})
		var peer managedWorkspace
		if a.managed != nil {
			peer, err = a.mountWorkspace(managed, in.Peers, in.Telemetry)
			if err != nil {
				return nil, nil, managedWorkspace{}, err
			}
		}
		return base, newWorkspaceCommands(base, plan.WorkspaceCommands), peer, nil
	})
	if a.managed != nil {
		return shared
	}
	settings := a.configured
	return fx.Options(shared, fx.Invoke(func(server *grpc.Server, service *workspace.Service, commands *workspace.ApprovedCommands) {
		workspacev1.RegisterWorkspaceServiceServer(server, grpctransport.NewWorkspaceServer(service, settings.WorkspaceDelegation, settings.Identity))
		if len(settings.WorkspaceCommands) != 0 {
			workspacev1.RegisterApprovedCommandServiceServer(server, grpctransport.NewApprovedCommandServer(commands.Invoke, settings.CommandDelegation, settings.Identity))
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
		policy := a.configured.Identity
		var live *inboxLiveIngress
		if a.managed != nil {
			decisions, err := in.Peers.inboxAuthority()
			if err != nil {
				return nil, err
			}
			live = &inboxLiveIngress{authority: a.managed.Access.AuthorityID, decisions: decisions,
				tls: a.sockets[manifestInboxPublic].TLS, options: in.Telemetry.serverOptions()}
		}
		service, server, store, err := buildInbox(ctx, db, a.plan.InboxLease, policy, live)
		if err != nil {
			return nil, err
		}
		in.Resources.own(in.Lifecycle, func(context.Context) error { return store.Close() })
		if a.managed != nil {
			a.sockets[manifestInboxPublic].receiver = server
		}
		return service, nil
	})
	if a.managed != nil {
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
		if a.managed != nil {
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
		targets.Resources.own(targets.Lifecycle, func(context.Context) error {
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
		if a.managed != nil {
			socket := &a.sockets[manifestExecutionPublic]
			socket.receiver = grpctransport.NewManagedExecutionReceiver(socket.TLS, service, assignments, a.managed.Access.AuthorityID, decisions, tel.serverOptions()...)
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
		return process, nil
	})
	if a.managed != nil {
		return shared
	}
	return fx.Options(shared, fx.Invoke(func(server *grpc.Server, process *executionProcess) {
		grpctransport.RegisterConfiguredExecution(server, process.service, func(actor identity.Actor) bool {
			_, ok := settings.Execution.WorkloadFor(actor)
			return ok
		})
	}))
}
