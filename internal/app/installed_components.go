package app

import (
	"context"
	"errors"
	"sync"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/inboxclient"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	"go.uber.org/fx"
)

type installedComponents struct {
	workers       *execution.Service
	stopObservers func()
	cleanup       []func()
}

func (c *installedComponents) own(closeResource func() error) {
	c.cleanup = append(c.cleanup, func() { _ = closeResource() })
}

func (c *installedComponents) close() {
	for i := len(c.cleanup) - 1; i >= 0; i-- {
		c.cleanup[i]()
	}
}

func (c *installedComponents) mount(ctx context.Context, ready bootstrapReady, sockets *manifestSockets, programs runtimePrograms, tel *telemetry) error {
	modules := map[Role]fx.Option{
		bootstrapAccessRole: fx.Invoke(func(installedPeers) {}),
		Inbox: fx.Options(
			fx.Provide(func(peers installedPeers) (*inbox.Service, error) {
				return c.mountInbox(ctx, ready, sockets, peers, tel)
			}),
			fx.Invoke(func(*inbox.Service) {}),
		),
		Workspace: fx.Options(
			fx.Provide(func(peers installedPeers) (managedWorkspace, error) {
				return c.mountWorkspace(ctx, ready, sockets, peers, tel)
			}),
			fx.Invoke(func(managedWorkspace) {}),
		),
		Execution: fx.Invoke(func(in struct {
			fx.In
			Peers     installedPeers
			Workspace managedWorkspace `optional:"true"`
			Inbox     *inbox.Service   `optional:"true"`
		}) error {
			var inboxPeer func(identity.Actor, string) execution.Inbox
			if in.Inbox != nil {
				inboxPeer = inboxclient.Joined(in.Inbox)
			}
			return c.mountExecution(ctx, ready, sockets, in.Peers, tel, in.Workspace.peer, inboxPeer)
		}),
		Gateway: fx.Invoke(func(in struct {
			fx.In
			Peers     installedPeers
			Workspace managedWorkspace `optional:"true"`
		}) error {
			return c.mountGateway(ctx, ready, sockets, programs, tel, in.Peers, in.Workspace.service)
		}),
	}
	base := []fx.Option{fx.NopLogger, fx.Provide(func() (installedPeers, error) {
		return c.mountAccess(ctx, ready, sockets)
	})}
	return fx.New(assembleRoles(ready.Roles, modules, base)...).Err()
}

func (c *installedComponents) mountAccess(ctx context.Context, ready bootstrapReady, sockets *manifestSockets) (installedPeers, error) {
	peers := installedPeers{access: ready.access, own: c.own}
	db := ready.Databases[bootstrapAccessRole]
	if !db.Selected() {
		return peers, nil
	}
	store, err := openInstalledAccess(ctx, db, peers.access.authorityID)
	if err != nil {
		return installedPeers{}, err
	}
	c.own(store.Close)
	if err := store.CheckEnrolled(ctx); err != nil {
		return installedPeers{}, err
	}
	if err := registerManifestAccess(sockets, ready.access, store); err != nil {
		return installedPeers{}, err
	}
	peers.localAccess = store
	return peers, nil
}

func (c *installedComponents) mountGateway(ctx context.Context, ready bootstrapReady, sockets *manifestSockets, programs runtimePrograms, tel *telemetry, peers installedPeers, workspace *workspace.Service) error {
	admission, err := peers.gatewayAdmission()
	if err != nil {
		return err
	}
	commands := newInstalledCommandRouter(workspace, ready.workspace, ready.gateway.workspaceBindings, programs)
	service, store, err := buildGateway(ctx, ready.Databases[Gateway], rpcauth.IsOperator, commands.Approves)
	if err != nil {
		return err
	}
	c.own(store.Close)
	runtime, err := newInstalledGateway(ready.gateway, sockets[manifestGatewayPublic].tls, service, admission, commands, tel)
	if err != nil {
		return err
	}
	c.cleanup = append(c.cleanup, runtime.closeTransports)
	sockets[manifestGatewayPublic].receiver = runtime.public
	if runtime.http != nil {
		sockets[manifestGatewayHTTP].receiver = runtime.http
	}
	return nil
}

func registerManifestAccess(sockets *manifestSockets, ready bootstrapAccessReady, store *access.Store) error {
	admin, err := grpctransport.NewAccessServer(store, sockets[manifestAccessPublic].tls)
	if err != nil {
		return err
	}
	sockets[manifestAccessPublic].receiver = admin
	for _, entry := range [...]struct {
		id   int
		plan *bootstrapDecisionReady
	}{
		{manifestInboxDecision, ready.inboxDecision},
		{manifestWorkspaceDecision, ready.workspaceDecision},
		{manifestExecutionDecision, ready.executionDecision},
		{manifestGatewayDecision, ready.gatewayDecision},
	} {
		if entry.plan == nil {
			continue
		}
		config, leaf := sockets[entry.id].tls, entry.plan.client
		var receiver *grpctransport.AccessReceiver
		var err error
		switch entry.id {
		case manifestInboxDecision:
			receiver, err = grpctransport.NewInboxAdmissionServer(store, config, leaf)
		case manifestWorkspaceDecision:
			receiver, err = grpctransport.NewWorkspaceAdmissionServer(store, config, leaf)
		case manifestExecutionDecision:
			receiver, err = grpctransport.NewExecutionAdmissionServer(store, config, leaf)
		case manifestGatewayDecision:
			receiver, err = grpctransport.NewSelectedGatewayAdmissionServer(store, config, leaf)
		}
		if err != nil {
			return err
		}
		sockets[entry.id].receiver = receiver
	}
	return nil
}

func (c *installedComponents) mountInbox(ctx context.Context, ready bootstrapReady, sockets *manifestSockets, peers installedPeers, tel *telemetry) (*inbox.Service, error) {
	decisions, err := peers.inboxAuthority()
	if err != nil {
		return nil, err
	}
	service, server, store, err := buildInbox(ctx, ready.Databases[Inbox], ready.inboxLease, identity.Namespaces{}, &inboxLiveIngress{
		authority: ready.access.authorityID, decisions: decisions, tls: sockets[manifestInboxPublic].tls, options: tel.serverOptions(),
	})
	if err != nil {
		return nil, err
	}
	c.own(store.Close)
	sockets[manifestInboxPublic].receiver = server
	return service, nil
}

type managedWorkspace struct {
	service *workspace.Service
	peer    execution.TrackedWorkspace
}

func (c *installedComponents) mountWorkspace(ctx context.Context, ready bootstrapReady, sockets *manifestSockets, peers installedPeers, tel *telemetry) (managedWorkspace, error) {
	decisions, err := peers.pairAuthority(Workspace)
	if err != nil {
		return managedWorkspace{}, err
	}
	config := ready.workspace
	provider := opensandbox.Config{URL: config.origin, APIKey: config.apiKey, TLS: &opensandbox.TLSConfig{
		LifecycleRootCAs: config.tls.RootCAs, LifecycleServerName: config.tls.ServerName, ExecdRootCAs: config.execdRoots,
	}}
	base, service, store, err := buildWorkspace(ctx, ready.Databases[Workspace], provider, workspace.Config{}, config.limits)
	if err != nil {
		return managedWorkspace{}, err
	}
	mounted := managedWorkspace{service: base}
	c.own(store.Close)
	c.stopObservers = sync.OnceFunc(service.StopObservers)
	c.cleanup = append(c.cleanup, c.stopObservers)
	server, err := newDirectWorkspaceReceiver(sockets[manifestWorkspacePublic].tls, service, ready.access.authorityID, decisions, tel.serverOptions()...)
	if err != nil {
		return managedWorkspace{}, err
	}
	sockets[manifestWorkspacePublic].receiver = server
	if ready.trackedGrants == nil {
		return mounted, nil
	}
	commands := newTrackedWorkspace(service, ready.trackedGrants, ready.access.authorityID, decisions)
	if peer := ready.workspaceExecution; peer != nil {
		sockets[manifestWorkspaceExecution].receiver = trackedWorkspaceReceiver(peer, commands, tel.serverOptions()...)
		return mounted, nil
	}
	if ready.execution == nil {
		return mounted, nil
	}
	socket, conn, err := joinedTrackedWorkspace(commands, tel.serverOptions(), tel.dialOptions()...)
	if err != nil {
		return managedWorkspace{}, err
	}
	sockets[manifestWorkspaceExecution] = socket
	c.own(conn.Close)
	mounted.peer = grpctransport.NewTrackedWorkspaceClient(conn)
	return mounted, nil
}

func (c *installedComponents) mountExecution(ctx context.Context, ready bootstrapReady, sockets *manifestSockets, peers installedPeers, tel *telemetry,
	workspacePeer execution.TrackedWorkspace, inboxPeer func(identity.Actor, string) execution.Inbox) error {
	decisions, err := peers.pairAuthority(Execution)
	if err != nil {
		return err
	}
	authority := ready.access.authorityID
	config := ready.execution
	workspacePeer, err = peers.trackedWorkspace(config, workspacePeer, tel)
	if err != nil {
		return err
	}
	inboxPeer, err = peers.executionInbox(config, inboxPeer, tel)
	if err != nil {
		return err
	}
	bearer := func(actor identity.Actor) string { return config.bearer(actor, executionLaunchPurpose) }
	admit := func(ctx context.Context, token string, owner identity.Actor, workload string) error {
		return admitInstalledPair(ctx, decisions, authority, token, owner, workload)
	}
	tracer := tel.programTracer()
	observe, err := tel.signalObserver()
	if err != nil {
		return err
	}
	cfg := execution.Config{MaxConcurrent: config.maxConcurrent, Tracer: tracer, ObserveSignal: observe,
		Runner: execution.WorkspaceRunner{Workspace: workspacePeer, Grants: ready.trackedGrants, Admit: admit,
			Bearer: bearer, ControlAddress: config.controlAddress, Tracer: tracer}}
	if inboxPeer != nil {
		cfg.ManagedInboxFor = execution.BindManagedInbox(inboxPeer, func(_ context.Context, actor identity.Actor) (string, error) {
			return config.bearer(actor, executionInboxPurpose), nil
		}, admit)
		cfg.DecodeSignal = execution.DecodeInboxSignal
	}
	admitAssignment := func(ctx context.Context, namespace, owner, workload string) error {
		token := bearer(identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workload}})
		if token == "" {
			return execution.ErrAssignmentUnavailable
		}
		err := admit(ctx, token, identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: owner}}, workload)
		if errors.Is(err, execution.ErrUnauthorized) {
			return execution.ErrAssignmentUnavailable
		}
		return err
	}
	service, assignments, err := buildExecution(ctx, ready.Databases[Execution], cfg, admitAssignment)
	if err != nil {
		return err
	}
	c.own(service.Close)
	c.workers = service
	sockets[manifestExecutionPublic].receiver = newSelectedExecutionServer(sockets[manifestExecutionPublic].tls, service, assignments, authority, decisions, tel.serverOptions()...)
	return nil
}
