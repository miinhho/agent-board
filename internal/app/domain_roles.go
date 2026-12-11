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
	if approvals != nil {
		return gateway.NewDirectServiceWithCommands(store, operator, approvals), store, nil
	}
	return gateway.NewService(store, operator), store, nil
}

type inboxLiveIngress struct {
	authority string
	decisions grpctransport.InboxAuthority
	tls       *tls.Config
	options   []grpc.ServerOption
}

func buildInbox(ctx context.Context, db config.Database, lease time.Duration, policy identity.Namespaces, live *inboxLiveIngress) (*inbox.Service, *grpc.Server, io.Closer, error) {
	store, err := openInboxStore(ctx, db)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open Inbox database: %w", err)
	}
	if live != nil {
		server, service, err := grpctransport.NewInboxServer(live.tls, store, lease, live.authority, live.decisions, live.options...)
		if err != nil {
			return nil, nil, nil, errors.Join(err, store.Close())
		}
		return service, server, store, nil
	}
	service, err := inbox.NewService(store, lease, policy)
	if err != nil {
		return nil, nil, nil, errors.Join(err, store.Close())
	}
	return service, nil, store, nil
}

func buildWorkspace(ctx context.Context, db config.Database, providerConfig opensandbox.Config, defaults workspace.Config, limits *workspace.CreatePolicyLimits) (*workspace.Service, *workspace.PolicyService, io.Closer, error) {
	provider, err := opensandbox.New(providerConfig)
	if err != nil {
		return nil, nil, nil, err
	}
	var store workspaceStore
	var managedStore installedWorkspaceStore
	if limits != nil {
		managedStore, err = openInstalledWorkspace(ctx, db)
		store = managedStore
	} else {
		store, err = openConfiguredWorkspaceStore(ctx, db)
	}
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open Workspace database: %w", err)
	}
	if err := store.SetProvider(ctx, config.WorkspaceProviderName); err != nil {
		return nil, nil, nil, errors.Join(fmt.Errorf("pin Workspace provider: %w", err), store.Close())
	}
	if limits != nil {
		managed, err := workspace.NewPolicyService(managedStore, provider, *limits, func(ctx context.Context, actor identity.Actor) (bool, error) {
			return rpcauth.IsOperator(ctx, actor), nil
		})
		if err != nil {
			return nil, nil, nil, errors.Join(err, store.Close())
		}
		return managed.Service, managed, store, nil
	}
	service, err := workspace.NewService(store, provider, defaults)
	if err != nil {
		return nil, nil, nil, errors.Join(err, store.Close())
	}
	return service, nil, store, nil
}

func buildExecution(ctx context.Context, db config.Database, cfg execution.Config, admission execution.WorkloadAssignmentAdmission) (*execution.Service, *execution.WorkloadAssignmentService, error) {
	if admission != nil {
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
	store, err := openConfiguredExecutionStore(ctx, db)
	if err != nil {
		return nil, nil, err
	}
	svc, err := execution.NewService(store, cfg)
	if err != nil {
		err = errors.Join(err, store.Close())
	}
	return svc, nil, err
}
