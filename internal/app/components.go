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
		in.Resources.own(store.Close)
		return service, nil
	})
	return fx.Options(service,
		fx.Provide(func(in struct {
			fx.In
			RoleResources
			Peers     installedPeers
			Commands  *workspace.ApprovedCommands `optional:"true"`
			Workspace managedWorkspace            `optional:"true"`
		}) (*gateway.CommandRouter, error) {
			settings := a.managed.RegisteredGateway
			capacity := len(a.programs)
			if settings != nil {
				capacity = len(settings.Routes)
			}
			router := newInstalledCommandRouter(in.Commands, a.plan.WorkspaceCommands, a.managed.Gateway.WorkspaceBindings, capacity)
			authority := a.managed.Access.AuthorityID
			switch {
			case settings != nil:
				conn, err := dialInstalledPeer(settings.Target, settings.TLS, in.Telemetry.dialOptions()...)
				if err != nil {
					return nil, err
				}
				in.Peers.own(conn.Close)
				client, err := grpctransport.NewRegisteredRuntimeClient(conn, settings.Grant, settings.WorkloadID,
					func(context.Context) (string, error) { return settings.Bearer, nil })
				if err != nil {
					return nil, err
				}
				for _, route := range settings.Routes {
					bindRegisteredRoute(router, route, authority, client.Invoke)
				}
			case in.Workspace.registered != nil:
				invoke := invokeJoinedRegisteredRuntime(in.Workspace.registered)
				for _, item := range a.programs {
					bindRegisteredRoute(router, item.route, authority, invoke)
				}
			}
			return router, nil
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
	}) (*workspace.ApprovedCommands, managedWorkspace, error) {
		plan := a.plan
		base, managed, store, err := buildWorkspace(a.open, plan.Databases[Workspace], plan.WorkspaceProvider, *plan.WorkspaceLimits)
		if err != nil {
			return nil, managedWorkspace{}, err
		}
		stopObservers := sync.OnceFunc(base.StopObservers)
		in.Resources.own(func() error {
			stopObservers()
			return store.Close()
		})
		registered, err := a.programs.workspaceCommands()
		if err != nil {
			return nil, managedWorkspace{}, err
		}
		if registered != nil {
			in.Resources.own(func() error { return registered.Close(context.Background()) })
		}
		peer, err := a.mountWorkspace(managed, registered, in.Peers, in.Telemetry)
		if err != nil {
			return nil, managedWorkspace{}, err
		}
		peer.stopObservers = stopObservers
		return newWorkspaceCommands(base, plan.WorkspaceCommands), peer, nil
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
		in.Resources.own(store.Close)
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
	start func(context.Context) error
	stop  func(context.Context) error
}

func (a assembly) executionModule() fx.Option {
	return fx.Provide(func(targets executionTargets) (*executionProcess, error) {
		tel := targets.Telemetry
		tracer := tel.programTracer()
		observe, err := tel.signalObserver()
		if err != nil {
			return nil, err
		}
		cfg := execution.Config{Tracer: tracer, ObserveSignal: observe, ExclusiveDispatch: a.exclusiveDispatch}
		decisions, admission, err := a.managedExecution(targets, &cfg)
		if err != nil {
			return nil, err
		}
		service, assignments, err := buildExecution(a.open, a.plan.Databases[Execution], cfg, admission)
		if err != nil {
			return nil, fmt.Errorf("open Execution database: %w", err)
		}
		targets.Resources.own(service.Close)
		socket := &a.sockets[manifestExecutionPublic]
		socket.receiver = grpctransport.NewManagedExecutionReceiver(socket.TLS, service, assignments, a.managed.Access.AuthorityID, decisions, tel.serverOptions()...)
		return &executionProcess{start: service.Start, stop: service.Stop}, nil
	})
}
