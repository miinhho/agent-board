package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/inboxclient"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type localWorkspaceCommands struct {
	service  *workspace.Service
	workload func(identity.Actor) (string, string, error)
}

func (c localWorkspaceCommands) Run(ctx context.Context, owner identity.Actor, workspaceID string, command workspace.Command) (workspace.RunResult, error) {
	if _, _, err := c.workload(owner); err != nil {
		return workspace.RunResult{}, err
	}
	return c.service.Run(ctx, owner, workspaceID, command)
}

func (c localWorkspaceCommands) StopAttempt(ctx context.Context, owner identity.Actor, workspaceID, attemptID string) (bool, error) {
	if _, _, err := c.workload(owner); err != nil {
		return false, err
	}
	return c.service.StopAttempt(ctx, owner, workspaceID, attemptID)
}

type installedPeers struct {
	access      config.AccessReady
	localAccess *access.Store
	own         func(func() error)
}

type installedExecutionAuthority interface {
	access.ScopeSource
	access.ExecutionPairSource
}

func (p installedPeers) trackedWorkspace(mode config.PeerMode, prepared *config.ExecutionReady, local execution.TrackedWorkspace, tel *telemetry) (execution.TrackedWorkspace, error) {
	if mode == config.PeerJoined {
		return local, nil
	}
	conn, err := dialInstalledPeer(prepared.WorkspaceAddress, prepared.WorkspaceTLS, tel.dialOptions()...)
	if err != nil {
		return nil, err
	}
	p.own(conn.Close)
	return grpctransport.NewTrackedWorkspaceClient(conn), nil
}

func (p installedPeers) executionInbox(mode config.PeerMode, prepared *config.ExecutionReady, local func(identity.Actor, string) execution.Inbox, tel *telemetry) (func(identity.Actor, string) execution.Inbox, error) {
	switch mode {
	case config.PeerJoined:
		return local, nil
	case config.PeerAbsent:
		return nil, nil
	}
	conn, err := dialInstalledPeer(prepared.InboxAddress, prepared.InboxTLS, tel.dialOptions()...)
	if err != nil {
		return nil, err
	}
	p.own(conn.Close)
	client := inboxv1.NewInboxServiceClient(conn)
	return func(actor identity.Actor, bearer string) execution.Inbox {
		return grpctransport.NewInboxClient(client, actor, bearer)
	}, nil
}

func dialInstalledPeer(target string, config *tls.Config, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+target, append(opts, grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(credentials.NewTLS(config)))...)
}
func (p installedPeers) inboxAuthority() (grpctransport.InboxAuthority, error) {
	if p.localAccess != nil {
		return p.localAccess, nil
	}
	client, err := grpctransport.NewInboxAdmissionClient(p.access.Target, p.access.AuthorityID, p.access.Clients[Inbox])
	if err != nil {
		return nil, err
	}
	p.own(client.Close)
	return client, nil
}

func (p installedPeers) pairAuthority(role Role) (installedExecutionAuthority, error) {
	if p.localAccess != nil {
		return p.localAccess, nil
	}
	var client *grpctransport.AccessPairClient
	var err error
	if role == Workspace {
		client, err = grpctransport.NewWorkspaceAdmissionClient(p.access.WorkspaceTarget, p.access.AuthorityID, p.access.Clients[Workspace])
	} else {
		client, err = grpctransport.NewExecutionAdmissionClient(p.access.ExecutionTarget, p.access.AuthorityID, p.access.Clients[Execution])
	}
	if err != nil {
		return nil, err
	}
	p.own(client.Close)
	return client, nil
}

func (p installedPeers) gatewayAdmission() (*gatewayAdmission, error) {
	if p.localAccess != nil {
		return &gatewayAdmission{
			authority: p.access.AuthorityID, source: p.localAccess,
			caller: p.localAccess.GetCaller, pushCredential: p.localAccess.CheckPushCredential,
		}, nil
	}
	client, err := grpctransport.NewGatewayAdmissionClient(p.access.GatewayTarget, p.access.AuthorityID, p.access.Clients[Gateway])
	if err != nil {
		return nil, err
	}
	p.own(client.Close)
	return &gatewayAdmission{authority: p.access.AuthorityID, source: client, caller: client.GetCaller,
		pushCredential: func(ctx context.Context, authority string, owner identity.Actor, id string) error {
			return grpctransport.DecodeAccessDecisionError(client.CheckPushCredential(ctx, authority, owner, id))
		},
	}, nil
}
func (a assembly) configuredExecution(targets executionTargets, result *execution.Config) (func() error, error) {
	settings := a.configured
	cfg, tel := settings.Execution, targets.Telemetry
	inboxIsRemote, remoteWorkspace := a.plan.ExecutionPeers.Inbox == config.PeerSplit, a.plan.ExecutionPeers.Workspace == config.PeerSplit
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
	newInbox := func(actor identity.Actor, _ string) execution.Inbox { return inboxclient.Local(targets.Inbox, actor) }
	if inboxIsRemote {
		var err error
		inboxConnection, err = dialService(cfg.InboxAddress, tel.dialOptions()...)
		if err != nil {
			return nil, fmt.Errorf("dial inbox: %w", err)
		}
		client := inboxv1.NewInboxServiceClient(inboxConnection)
		newInbox = func(actor identity.Actor, token string) execution.Inbox {
			return grpctransport.NewInboxClient(client, actor, token)
		}
	}
	admitWorker := func(owner identity.Actor) (identity.Actor, string, error) {
		worker, _ := cfg.WorkloadFor(owner)
		actor, err := settings.Identity.AdmitWorkload(owner, worker.SubjectID)
		return actor, worker.Token, err
	}
	result.InboxFor = func(owner identity.Actor) execution.Inbox {
		actor, token, err := admitWorker(owner)
		if err != nil {
			return nil
		}
		return newInbox(actor, token)
	}
	workload := func(owner identity.Actor) (string, string, error) {
		actor, token, err := admitWorker(owner)
		return actor.SubjectID, token, err
	}
	runner := execution.ConfiguredWorkspaceRunner{ControlAddress: a.plan.ControlAddress, Tracer: result.Tracer}
	if remoteWorkspace {
		var err error
		workspaceConnection, err = dialService(cfg.WorkspaceAddress, tel.dialOptions()...)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("dial workspace: %w", err), closeConnections())
		}
		runner.Workspace = grpctransport.ConfiguredWorkspaceClient{Client: workspacev1.NewWorkspaceServiceClient(workspaceConnection), Delegation: settings.WorkspaceDelegation, Workload: workload}
	} else {
		runner.Workspace = localWorkspaceCommands{service: targets.Workspace, workload: workload}
	}
	result.Runner = runner
	result.DecodeSignal, result.MaxConcurrent = execution.DecodeInboxSignal, a.plan.MaxConcurrent
	return closeConnections, nil
}

// dialService permits plaintext only with an explicit loopback address. A TLS
// target uses system trust and hostname validation, not a supplied bearer token.
func dialService(address string, options ...grpc.DialOption) (*grpc.ClientConn, error) {
	target, secure, err := config.PeerTarget(address)
	if err != nil {
		return nil, err
	}
	transport := insecure.NewCredentials()
	if secure {
		transport = credentials.NewTLS(nil)
	}
	return grpc.NewClient(target, append(options, grpc.WithNoProxy(), grpc.WithTransportCredentials(transport))...)
}
