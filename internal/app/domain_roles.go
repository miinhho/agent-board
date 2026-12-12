package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
	"google.golang.org/grpc"
)

func buildGateway(ctx context.Context, db config.Database, operator gateway.OperatorPolicy, approvals gateway.CommandApproval) (*gateway.Service, io.Closer, error) {
	store, err := openGatewayStore(ctx, db)
	if err != nil {
		return nil, nil, fmt.Errorf("open Gateway database: %w", err)
	}
	return gateway.NewDirectServiceWithCommands(store, operator, approvals), store, nil
}

type inboxLiveIngress struct {
	authority string
	decisions grpctransport.InboxAuthority
	tls       *tls.Config
	options   []grpc.ServerOption
}

func buildInbox(ctx context.Context, db config.Database, lease time.Duration, live inboxLiveIngress) (*inbox.Service, *grpc.Server, io.Closer, error) {
	store, err := openInboxStore(ctx, db)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open Inbox database: %w", err)
	}
	server, service, err := grpctransport.NewInboxServer(live.tls, store, lease, live.authority, live.decisions, live.options...)
	if err != nil {
		return nil, nil, nil, errors.Join(err, store.Close())
	}
	return service, server, store, nil
}

func buildWorkspace(ctx context.Context, db config.Database, providerConfig opensandbox.Config, limits workspace.CreatePolicyLimits) (*workspace.Service, *workspace.PolicyService, io.Closer, error) {
	provider, err := opensandbox.New(providerConfig)
	if err != nil {
		return nil, nil, nil, err
	}
	store, err := openInstalledWorkspace(ctx, db)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open Workspace database: %w", err)
	}
	if err := store.PinProviderOrigin(ctx, config.WorkspaceProviderName, providerConfig.URL); err != nil {
		return nil, nil, nil, errors.Join(fmt.Errorf("pin Workspace provider: %w", err), store.Close())
	}
	managed, err := workspace.NewPolicyService(store, provider, limits, func(ctx context.Context, actor identity.Actor) (bool, error) {
		return rpcauth.IsOperator(ctx, actor), nil
	})
	if err != nil {
		return nil, nil, nil, errors.Join(err, store.Close())
	}
	return managed.Service, managed, store, nil
}

func buildExecution(ctx context.Context, db config.Database, cfg execution.Config, admission execution.WorkloadAssignmentAdmission) (*execution.Service, *execution.WorkloadAssignmentService, error) {
	store, err := openInstalledExecution(ctx, db)
	if err != nil {
		return nil, nil, err
	}
	svc, assignments, err := execution.NewManagedWorkloadAssignmentServices(store, cfg, func(ctx context.Context, actor identity.Actor) (bool, error) {
		return rpcauth.IsOperator(ctx, actor), nil
	}, admission)
	if err != nil {
		err = errors.Join(err, store.Close())
	}
	return svc, assignments, err
}
