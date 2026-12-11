package app

import (
	"context"
	"errors"
	"time"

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

type installedComponents struct {
	workers       *executionProcess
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

func (a assembly) installedOptions(tel *telemetry) fx.Option {
	resources := &buildResources{}
	base := []fx.Option{fx.NopLogger, fx.Supply(resources, databaseStartupTimeout(10*time.Second)),
		fx.Provide(func() *telemetry { return tel }, a.mountAccess),
	}
	return fx.Options(assembleRoles(a.installed.Roles, a.modules(), base)...)
}

func (a assembly) mountAccess() (installedPeers, error) {
	ready, sockets := a.installed, a.sockets
	peers := installedPeers{access: ready.Access, own: a.activation.own}
	db := ready.Databases[bootstrapAccessRole]
	if !db.Selected() {
		return peers, nil
	}
	store, err := openInstalledAccess(a.open, db, peers.access.AuthorityID)
	if err != nil {
		return installedPeers{}, err
	}
	a.activation.own(store.Close)
	if err := store.CheckEnrolled(a.open); err != nil {
		return installedPeers{}, err
	}
	if err := registerManifestAccess(sockets, ready.Access, store); err != nil {
		return installedPeers{}, err
	}
	peers.localAccess = store
	return peers, nil
}

func (a assembly) mountGateway(service *gateway.Service, commands *commandRouter, tel *telemetry, peers installedPeers) error {
	admission, err := peers.gatewayAdmission()
	if err != nil {
		return err
	}
	sockets := a.sockets
	runtime, err := newInstalledGateway(a.installed.Gateway, sockets[manifestGatewayPublic].TLS, service, admission, commands, tel)
	if err != nil {
		return err
	}
	a.activation.cleanup = append(a.activation.cleanup, runtime.closeTransports)
	sockets[manifestGatewayPublic].receiver = runtime.public
	if runtime.http != nil {
		sockets[manifestGatewayHTTP].receiver = runtime.http
	}
	return nil
}

func registerManifestAccess(sockets *manifestSockets, ready bootstrapAccessReady, store *access.Store) error {
	admin, err := grpctransport.NewAccessServer(store, sockets[manifestAccessPublic].TLS)
	if err != nil {
		return err
	}
	sockets[manifestAccessPublic].receiver = admin
	for _, entry := range [...]struct {
		id   int
		plan *bootstrapDecisionReady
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
			receiver, err = grpctransport.NewSelectedGatewayAdmissionServer(store, config, leaf)
		}
		if err != nil {
			return err
		}
		sockets[entry.id].receiver = receiver
	}
	return nil
}

type managedWorkspace struct {
	peer execution.TrackedWorkspace
}

func (a assembly) mountWorkspace(service *workspace.PolicyService, peers installedPeers, tel *telemetry) (managedWorkspace, error) {
	decisions, err := peers.pairAuthority(Workspace)
	if err != nil {
		return managedWorkspace{}, err
	}
	ready, sockets := a.installed, a.sockets
	var mounted managedWorkspace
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
	a.activation.own(conn.Close)
	mounted.peer = grpctransport.NewTrackedWorkspaceClient(conn)
	return mounted, nil
}

func (a assembly) managedExecution(targets executionTargets, cfg *execution.Config) (installedExecutionAuthority, execution.WorkloadAssignmentAdmission, error) {
	ready, peers, tel := a.installed, targets.Peers, targets.Telemetry
	decisions, err := peers.pairAuthority(Execution)
	if err != nil {
		return nil, nil, err
	}
	authority, settings := ready.Access.AuthorityID, ready.Execution
	workspacePeer, err := peers.trackedWorkspace(ready.ExecutionPeers.Workspace, settings, targets.Tracked.peer, tel)
	if err != nil {
		return nil, nil, err
	}
	var inboxPeer func(identity.Actor, string) execution.Inbox
	if ready.ExecutionPeers.Inbox == config.PeerJoined {
		inboxPeer = inboxclient.Joined(targets.Inbox)
	}
	inboxPeer, err = peers.executionInbox(ready.ExecutionPeers.Inbox, settings, inboxPeer, tel)
	if err != nil {
		return nil, nil, err
	}
	bearer := func(actor identity.Actor) string { return settings.Bearer(actor, executionLaunchPurpose) }
	admit := func(ctx context.Context, token string, owner identity.Actor, workload string) error {
		return execution.AdmitWorkloadPair(ctx, decisions, authority, token, owner, workload)
	}
	cfg.MaxConcurrent = settings.MaxConcurrent
	cfg.Runner = execution.WorkspaceRunner{Workspace: workspacePeer, Grants: ready.TrackedGrants, Admit: admit,
		Bearer: bearer, ControlAddress: settings.ControlAddress, Tracer: cfg.Tracer}
	if inboxPeer != nil {
		cfg.ManagedInboxFor = execution.BindManagedInbox(inboxPeer, func(_ context.Context, actor identity.Actor) (string, error) {
			return settings.Bearer(actor, executionInboxPurpose), nil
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
	return decisions, admitAssignment, nil
}
