package app

import (
	"context"
	"crypto/tls"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type installedPeers struct {
	access      config.AccessReady
	localAccess *access.Store
	own         func(func() error)
}

type installedExecutionAuthority interface {
	access.ScopeSource
	access.ExecutionPairSource
}

type installedWorkspaceAuthority interface {
	installedExecutionAuthority
	access.RegisteredRuntimeSource
}

func (p installedPeers) workspaceAuthority() (installedWorkspaceAuthority, error) {
	if p.localAccess != nil {
		return p.localAccess, nil
	}
	client, err := grpctransport.NewWorkspaceAdmissionClient(p.access.WorkspaceTarget, p.access.AuthorityID, p.access.Clients[Workspace])
	if err != nil {
		return nil, err
	}
	p.own(client.Close)
	return client, nil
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

func (p installedPeers) executionAuthority() (installedExecutionAuthority, error) {
	if p.localAccess != nil {
		return p.localAccess, nil
	}
	client, err := grpctransport.NewExecutionAdmissionClient(p.access.ExecutionTarget, p.access.AuthorityID, p.access.Clients[Execution])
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
			inventory: p.access.GatewayInventoryOIDC.Bind(p.localAccess),
		}, nil
	}
	client, err := grpctransport.NewGatewayAdmissionClient(p.access.GatewayTarget, p.access.AuthorityID, p.access.Clients[Gateway])
	if err != nil {
		return nil, err
	}
	p.own(client.Close)
	return &gatewayAdmission{authority: p.access.AuthorityID, source: client, caller: client.GetCaller,
		inventory: client.AdmitInventory,
		pushCredential: func(ctx context.Context, authority string, owner identity.Actor, id string) error {
			return grpctransport.DecodeAccessDecisionError(client.CheckPushCredential(ctx, authority, owner, id))
		},
	}, nil
}
