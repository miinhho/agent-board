package app

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"sync"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
)

func (a assembly) gatewayModule() fx.Option {
	service := fx.Provide(func(in struct {
		fx.In
		RoleResources
		Commands *gateway.CommandRouter
	}) (*gateway.Service, error) {
		service, store, err := buildGateway(a.open, a.plan.Databases[Gateway], rpcauth.IsOperator, in.Commands.Approves)
		if err != nil {
			return nil, err
		}
		in.Resources.own(in.Lifecycle, func(context.Context) error { return store.Close() })
		return service, nil
	})
	return fx.Options(service, fx.Supply(a.programs),
		fx.Provide(func(in struct {
			fx.In
			Commands *workspace.ApprovedCommands `optional:"true"`
			Programs runtimePrograms
		}) *gateway.CommandRouter {
			return newInstalledCommandRouter(in.Commands, a.plan.WorkspaceCommands, a.managed.Gateway.WorkspaceBindings, in.Programs)
		}),
		fx.Invoke(a.mountGateway),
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

func (a assembly) workspaceModule() fx.Option {
	return fx.Provide(func(in struct {
		fx.In
		RoleResources
		Peers installedPeers
	}) (*workspace.Service, *workspace.ApprovedCommands, managedWorkspace, error) {
		plan := a.plan
		base, managed, store, err := buildWorkspace(a.open, plan.Databases[Workspace], plan.WorkspaceProvider, *plan.WorkspaceLimits)
		if err != nil {
			return nil, nil, managedWorkspace{}, err
		}
		stopObservers := sync.OnceFunc(base.StopObservers)
		in.Resources.own(in.Lifecycle, func(context.Context) error {
			stopObservers()
			return store.Close()
		})
		peer, err := a.mountWorkspace(managed, in.Peers, in.Telemetry)
		if err != nil {
			return nil, nil, managedWorkspace{}, err
		}
		return base, newWorkspaceCommands(base, plan.WorkspaceCommands), peer, nil
	})
}

func (a assembly) inboxModule() fx.Option {
	provide := fx.Provide(func(in struct {
		fx.In
		RoleResources
		Peers installedPeers
	}) (*inbox.Service, error) {
		decisions, err := in.Peers.inboxAuthority()
		if err != nil {
			return nil, err
		}
		live := inboxLiveIngress{authority: a.managed.Access.AuthorityID, decisions: decisions,
			tls: a.sockets[manifestInboxPublic].TLS, options: in.Telemetry.serverOptions()}
		service, server, store, err := buildInbox(a.open, a.plan.Databases[Inbox], a.plan.InboxLease, live)
		if err != nil {
			return nil, err
		}
		in.Resources.own(in.Lifecycle, func(context.Context) error { return store.Close() })
		a.sockets[manifestInboxPublic].receiver = server
		return service, nil
	})
	return fx.Options(provide, fx.Invoke(func(*inbox.Service) {}))
}

type executionTargets struct {
	fx.In
	RoleResources
	Inbox   *inbox.Service `optional:"true"`
	Peers   installedPeers
	Tracked managedWorkspace `optional:"true"`
}

type executionProcess struct {
	workers fx.Hook
}

func (a assembly) executionModule() fx.Option {
	return fx.Provide(func(targets executionTargets) (*executionProcess, error) {
		tel := targets.Telemetry
		tracer := tel.programTracer()
		observe, err := tel.signalObserver()
		if err != nil {
			return nil, err
		}
		cfg := execution.Config{Tracer: tracer, ObserveSignal: observe}
		decisions, admission, err := a.managedExecution(targets, &cfg)
		if err != nil {
			return nil, err
		}
		service, assignments, err := buildExecution(a.open, a.plan.Databases[Execution], cfg, admission)
		if err != nil {
			return nil, fmt.Errorf("open Execution database: %w", err)
		}
		started := false
		targets.Resources.own(targets.Lifecycle, func(context.Context) error {
			// A Stop timeout does not make the store safe to close.
			if started {
				return nil
			}
			return service.Close()
		})
		socket := &a.sockets[manifestExecutionPublic]
		socket.receiver = grpctransport.NewManagedExecutionReceiver(socket.TLS, service, assignments, a.managed.Access.AuthorityID, decisions, tel.serverOptions()...)
		process := &executionProcess{workers: fx.Hook{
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
}
