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

func (c *installedComponents) mount(ctx context.Context, ready bootstrapReady, sockets *manifestSockets, tel *telemetry) error {
	peers := installedPeers{access: ready.access, own: c.own}
	if db := ready.databases[bootstrapAccessRole]; db.selected() {
		store, err := openInstalledAccess(ctx, db, peers.access.authorityID)
		if err != nil {
			return err
		}
		c.own(store.Close)
		if err := store.CheckEnrolled(ctx); err != nil {
			return err
		}
		if err := registerManifestAccess(sockets, ready.access, store); err != nil {
			return err
		}
		peers.localAccess = store
	}
	var inboxPeer func(identity.Actor, string) execution.Inbox
	if db := ready.databases[Inbox]; db.selected() {
		service, err := c.mountInbox(ctx, ready, sockets, peers, tel)
		if err != nil {
			return err
		}
		inboxPeer = inboxclient.Joined(service)
	}
	var workspacePeer execution.TrackedWorkspace
	if ready.workspace != nil {
		commands, err := c.mountWorkspace(ctx, ready, sockets, peers, tel)
		if err != nil {
			return err
		}
		if commands != nil {
			workspacePeer = commands
		}
	}
	if ready.execution != nil {
		if err := c.mountExecution(ctx, ready, sockets, peers, tel, workspacePeer, inboxPeer); err != nil {
			return err
		}
	}
	if ready.gateway != nil {
		admission, err := peers.gatewayAdmission()
		if err != nil {
			return err
		}
		store, err := openInstalledGateway(ctx, ready.databases[Gateway])
		if err != nil {
			return err
		}
		c.own(store.Close)
		runtime, err := newInstalledGateway(ready.gateway, sockets[manifestGatewayPublic].tls, store, admission, tel)
		if err != nil {
			return err
		}
		c.cleanup = append(c.cleanup, runtime.closeTransports)
		sockets[manifestGatewayPublic].receiver = runtime.public
		if runtime.http != nil {
			sockets[manifestGatewayHTTP].receiver = runtime.http
		}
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
	store, err := openInstalledInbox(ctx, ready.databases[Inbox])
	if err != nil {
		return nil, err
	}
	c.own(store.Close)
	server, service, err := grpctransport.NewInboxServer(sockets[manifestInboxPublic].tls, store, ready.inboxLease, ready.access.authorityID, decisions, tel.serverOptions()...)
	if err != nil {
		return nil, err
	}
	sockets[manifestInboxPublic].receiver = server
	return service, nil
}

func (c *installedComponents) mountWorkspace(ctx context.Context, ready bootstrapReady, sockets *manifestSockets, peers installedPeers, tel *telemetry) (*workspace.TrackedCommands, error) {
	decisions, err := peers.pairAuthority(Workspace)
	if err != nil {
		return nil, err
	}
	config := ready.workspace
	provider, err := opensandbox.New(opensandbox.Config{URL: config.origin, APIKey: config.apiKey, TLS: &opensandbox.TLSConfig{
		LifecycleRootCAs: config.tls.RootCAs, LifecycleServerName: config.tls.ServerName, ExecdRootCAs: config.execdRoots,
	}})
	if err != nil {
		return nil, err
	}
	store, err := openInstalledWorkspace(ctx, ready.databases[Workspace])
	if err != nil {
		return nil, err
	}
	c.own(store.Close)
	if err := store.SetProvider(ctx, workspaceProviderName); err != nil {
		return nil, err
	}
	service, err := workspace.NewPolicyService(store, provider, *config.limits, func(ctx context.Context, actor identity.Actor) (bool, error) {
		return rpcauth.IsOperator(ctx, actor), nil
	})
	if err != nil {
		return nil, err
	}
	c.stopObservers = sync.OnceFunc(service.StopObservers)
	c.cleanup = append(c.cleanup, c.stopObservers)
	server, err := newDirectWorkspaceReceiver(sockets[manifestWorkspacePublic].tls, service, ready.access.authorityID, decisions, tel.serverOptions()...)
	if err != nil {
		return nil, err
	}
	sockets[manifestWorkspacePublic].receiver = server
	if ready.trackedGrants == nil {
		return nil, nil
	}
	commands := newTrackedWorkspace(service, ready.trackedGrants, ready.access.authorityID, decisions)
	if peer := ready.workspaceExecution; peer != nil {
		sockets[manifestWorkspaceExecution].receiver = trackedWorkspaceReceiver(peer, commands, tel.serverOptions()...)
	}
	return commands, nil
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
		binding := managedExecutionInbox{authority: authority, access: decisions, consumer: inboxPeer,
			bearer: func(_ context.Context, actor identity.Actor) (string, error) {
				return config.bearer(actor, executionInboxPurpose), nil
			}}
		cfg.ManagedInboxFor, cfg.DecodeSignal = binding.bind, decodeSignal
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
	store, err := openInstalledExecution(ctx, ready.databases[Execution])
	if err != nil {
		return err
	}
	c.own(store.Close)
	service, assignments, err := execution.NewManagedWorkloadAssignmentServices(store, cfg, func(ctx context.Context, actor identity.Actor) (bool, error) {
		return rpcauth.IsOperator(ctx, actor), nil
	}, admitAssignment)
	if err != nil {
		return err
	}
	c.workers = service
	sockets[manifestExecutionPublic].receiver = newSelectedExecutionServer(sockets[manifestExecutionPublic].tls, service, assignments, authority, decisions, tel.serverOptions()...)
	return nil
}
