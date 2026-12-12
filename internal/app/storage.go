package app

import (
	"context"
	"io"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/gateway"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/inbox"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

type gatewayStore interface {
	gateway.Store
	gateway.DirectStore
	io.Closer
}

func openGatewayStore(ctx context.Context, db config.Database) (gatewayStore, error) {
	if db.Server != nil {
		return gatewaystorage.OpenInstalledServer(ctx, *db.Server)
	}
	return gatewaystorage.OpenSQLite(ctx, db.SQLite)
}

type workspaceStore interface {
	workspace.Store
	io.Closer
	PinProviderOrigin(context.Context, string, string) error
}

type inboxStore interface {
	inbox.Store
	io.Closer
}

func openInboxStore(ctx context.Context, db config.Database) (inboxStore, error) {
	if db.Server != nil {
		return inboxstorage.OpenInstalledServer(ctx, *db.Server)
	}
	return inboxstorage.OpenSQLite(ctx, db.SQLite)
}

func openInstalledAccess(ctx context.Context, db config.Database, authority string) (*access.Store, error) {
	if db.Server != nil {
		return accessstorage.OpenInstalledServer(ctx, *db.Server, authority)
	}
	return accessstorage.OpenInstalledSQLite(ctx, db.SQLite, authority)
}

type installedWorkspaceStore interface {
	workspace.PolicyStore
	workspaceStore
}

func openInstalledWorkspace(ctx context.Context, db config.Database) (installedWorkspaceStore, error) {
	if db.Server != nil {
		return workspacestorage.OpenInstalledServer(ctx, *db.Server)
	}
	return workspacestorage.OpenSQLiteWithCreatePolicy(ctx, db.SQLite)
}

func openInstalledExecution(ctx context.Context, db config.Database) (*executionstorage.WorkloadAssignmentStore, error) {
	if db.Server != nil {
		return executionstorage.OpenInstalledServer(ctx, *db.Server)
	}
	return executionstorage.OpenInstalledSQLite(ctx, db.SQLite)
}
