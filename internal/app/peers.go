package app

import (
	"context"
	"crypto/tls"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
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
	access      bootstrapAccessReady
	localAccess *access.Store
	own         func(func() error)
}

type installedExecutionAuthority interface {
	grpctransport.ScopeSource
	executionPairAdmission
}

func (p installedPeers) trackedWorkspace(config *bootstrapExecutionReady, local execution.TrackedWorkspace, tel *telemetry) (execution.TrackedWorkspace, error) {
	if local != nil {
		return local, nil
	}
	conn, err := dialInstalledPeer(config.workspaceAddress, config.workspaceTLS, tel.dialOptions()...)
	if err != nil {
		return nil, err
	}
	p.own(conn.Close)
	return grpctransport.NewTrackedWorkspaceClient(conn), nil
}

func (p installedPeers) executionInbox(config *bootstrapExecutionReady, local func(identity.Actor, string) execution.Inbox, tel *telemetry) (func(identity.Actor, string) execution.Inbox, error) {
	if config.inboxAddress == "" {
		return local, nil
	}
	conn, err := dialInstalledPeer(config.inboxAddress, config.inboxTLS, tel.dialOptions()...)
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
	client, err := grpctransport.NewInboxAdmissionClient(p.access.target, p.access.authorityID, p.access.clients[Inbox])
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
		client, err = grpctransport.NewWorkspaceAdmissionClient(p.access.workspaceTarget, p.access.authorityID, p.access.clients[Workspace])
	} else {
		client, err = grpctransport.NewExecutionAdmissionClient(p.access.executionTarget, p.access.authorityID, p.access.clients[Execution])
	}
	if err != nil {
		return nil, err
	}
	p.own(client.Close)
	return client, nil
}

func (p installedPeers) gatewayAdmission() (*gatewayAdmission, error) {
	if p.localAccess != nil {
		return &gatewayAdmission{authority: p.access.authorityID, source: p.localAccess, pushCredential: p.localAccess.CheckPushCredential,
			caller: func(ctx context.Context, bearer string) (*accessv1.GetCallerResponse, error) {
				return grpctransport.ReadAccessCaller(ctx, p.localAccess, bearer)
			}}, nil
	}
	client, err := grpctransport.NewGatewayAdmissionClient(p.access.gatewayTarget, p.access.authorityID, p.access.clients[Gateway])
	if err != nil {
		return nil, err
	}
	p.own(client.Close)
	return &gatewayAdmission{authority: p.access.authorityID, source: client, caller: client.GetCaller, pushCredential: client.CheckPushCredential}, nil
}
