package app

import (
	"context"
	"crypto/tls"

	"google.golang.org/grpc"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/inboxclient"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
)

func (a assembly) installedOptions(telemetrySettings *config.OTLPReady, resources *buildResources, servers *manifestServers) fx.Option {
	base := []fx.Option{fx.NopLogger, fx.Supply(resources, servers), fx.Provide(
		func() (*telemetry, error) {
			return newExplicitTelemetry(a.open, resources, a.plan.Roles, telemetrySettings)
		}, a.mountAccess,
	)}
	return fx.Options(
		fx.Options(assembleRoles(a.plan.Roles, a.modules(), base)...),
		fx.Invoke(func(in struct {
			fx.In
			Execution *executionProcess `optional:"true"`
			Workspace managedWorkspace  `optional:"true"`
			Telemetry *telemetry
		}, servers *manifestServers) {
			servers.execution = in.Execution
			servers.stopObservers = in.Workspace.stopObservers
		}),
	)
}

func (a assembly) mountAccess(resources *buildResources) (installedPeers, error) {
	ready := a.managed
	peers := installedPeers{access: ready.Access, own: resources.own}
	db := a.plan.Databases[config.Access]
	if !db.Selected() {
		return peers, nil
	}
	store, err := openInstalledAccess(a.open, db, peers.access.AuthorityID)
	if err != nil {
		return installedPeers{}, err
	}
	peers.own(store.Close)
	if err := store.CheckEnrolled(a.open); err != nil {
		return installedPeers{}, err
	}
	peers.localAccess = store
	return peers, nil
}

func (a assembly) registerAccess(peers installedPeers) error {
	return registerManifestAccess(a.sockets, peers.access, peers.localAccess)
}

func (a assembly) mountGateway(service *gateway.Service, commands *gateway.CommandRouter, tel *telemetry, peers installedPeers) error {
	admission, err := peers.gatewayAdmission()
	if err != nil {
		return err
	}
	admission.registered = a.managed.RegisteredGateway != nil || len(a.programs) != 0
	sockets := a.sockets
	runtime, err := newInstalledGateway(a.managed.Gateway, a.plan.GatewayRoutes, sockets[manifestGatewayPublic].TLS, service, admission, commands, tel)
	if err != nil {
		return err
	}
	peers.own(func() error { runtime.closeTransports(); return nil })
	sockets[manifestGatewayPublic].receiver = runtime.public
	if runtime.http != nil {
		sockets[manifestGatewayHTTP].receiver = runtime.http
	}
	return nil
}

func registerManifestAccess(sockets *manifestSockets, ready config.AccessReady, store *access.Store) error {
	admin, err := grpctransport.NewAccessServer(store, sockets[manifestAccessPublic].TLS)
	if err != nil {
		return err
	}
	sockets[manifestAccessPublic].receiver = admin
	for _, entry := range [...]struct {
		id   int
		plan *config.DecisionReady
	}{
		{manifestInboxDecision, ready.InboxDecision},
		{manifestWorkspaceDecision, ready.WorkspaceDecision},
		{manifestExecutionDecision, ready.ExecutionDecision},
		{manifestGatewayDecision, ready.GatewayDecision},
	} {
		if entry.plan == nil {
			continue
		}
		config, leaf := sockets[entry.id].TLS, entry.plan.Client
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
			receiver, err = grpctransport.NewSelectedGatewayAdmissionServer(store, config, leaf, ready.GatewayInventoryOIDC.Bind(store))
		}
		if err != nil {
			return err
		}
		sockets[entry.id].receiver = receiver
	}
	return nil
}

type managedWorkspace struct {
	peer          execution.TrackedWorkspace
	registered    *workspace.RegisteredCommands
	stopObservers func()
}

func (a assembly) mountWorkspace(service *workspace.PolicyService, registered *workspace.RegisteredCommands, peers installedPeers, tel *telemetry) (managedWorkspace, error) {
	decisions, err := peers.workspaceAuthority()
	if err != nil {
		return managedWorkspace{}, err
	}
	ready, sockets := a.managed, a.sockets
	mounted := managedWorkspace{registered: registered}
	if settings := ready.RegisteredWorkspace; settings != nil {
		receiver := settings.Receiver
		configTLS := receiver.TLS.Clone()
		configTLS.ClientAuth = tls.RequireAndVerifyClientCert
		configTLS.VerifyConnection = config.VerifyPeerLeaf(receiver.Client)
		configTLS.SessionTicketsDisabled = true
		server := roleGRPC(configTLS, append(tel.serverOptions(), grpc.WaitForHandlers(true),
			grpc.MaxRecvMsgSize(grpctransport.RegisteredRuntimeMaxRequestBytes),
			grpc.MaxSendMsgSize(grpctransport.RegisteredRuntimeMaxResponseBytes))...)
		if err := grpctransport.RegisterRegisteredRuntimeServer(server, registered, decisions, settings.Grant, ready.Access.AuthorityID, settings.WorkloadID); err != nil {
			return managedWorkspace{}, err
		}
		sockets[manifestWorkspaceRegistered].receiver = server
	}
	server, err := grpctransport.NewManagedWorkspaceReceiver(sockets[manifestWorkspacePublic].TLS, service, ready.Access.AuthorityID, decisions, tel.serverOptions()...)
	if err != nil {
		return managedWorkspace{}, err
	}
	sockets[manifestWorkspacePublic].receiver = server
	if ready.TrackedGrants == nil {
		return mounted, nil
	}
	commands := workspace.NewTrackedCommands(service, ready.TrackedGrants, ready.Access.AuthorityID, decisions)
	if peer := ready.WorkspaceExecution; peer != nil {
		sockets[manifestWorkspaceExecution].receiver = trackedWorkspaceReceiver(peer, commands, tel.serverOptions()...)
		return mounted, nil
	}
	if ready.Execution == nil {
		return mounted, nil
	}
	socket, conn, err := joinedTrackedWorkspace(commands, tel.serverOptions(), tel.dialOptions()...)
	if err != nil {
		return managedWorkspace{}, err
	}
	sockets[manifestWorkspaceExecution] = socket
	peers.own(conn.Close)
	mounted.peer = grpctransport.NewTrackedWorkspaceClient(conn)
	return mounted, nil
}

func (a assembly) managedExecution(targets executionTargets, cfg *execution.Config) (installedExecutionAuthority, execution.WorkloadAssignmentAdmission, error) {
	ready, peers, tel := a.managed, targets.Peers, targets.Telemetry
	decisions, err := peers.executionAuthority()
	if err != nil {
		return nil, nil, err
	}
	authority, settings := ready.Access.AuthorityID, ready.Execution
	workspacePeer, err := peers.trackedWorkspace(a.plan.ExecutionPeers.Workspace, settings, targets.Tracked.peer, tel)
	if err != nil {
		return nil, nil, err
	}
	var inboxPeer func(identity.Actor, string) execution.Inbox
	if a.plan.ExecutionPeers.Inbox == config.PeerJoined {
		inboxPeer = inboxclient.Joined(targets.Inbox)
	}
	inboxPeer, err = peers.executionInbox(a.plan.ExecutionPeers.Inbox, settings, inboxPeer, tel)
	if err != nil {
		return nil, nil, err
	}
	bearer := func(actor identity.Actor) string { return settings.Bearer(actor, config.ExecutionLaunchPurpose) }
	admit := func(ctx context.Context, token string, owner identity.Actor, workload string) error {
		return execution.AdmitWorkloadPair(ctx, decisions, authority, token, owner, workload)
	}
	cfg.MaxConcurrent = a.plan.MaxConcurrent
	cfg.Runner = execution.WorkspaceRunner{Workspace: workspacePeer, Grants: ready.TrackedGrants, Admit: admit,
		Bearer: bearer, ControlAddress: a.plan.ControlAddress, Tracer: cfg.Tracer}
	if inboxPeer != nil {
		cfg.ManagedInboxFor = execution.BindManagedInbox(inboxPeer, func(_ context.Context, actor identity.Actor) (string, error) {
			return settings.Bearer(actor, config.ExecutionInboxPurpose), nil
		}, admit)
		cfg.DecodeSignal = execution.DecodeInboxSignal
	}
	return decisions, execution.BindWorkloadAssignment(bearer, admit), nil
}
