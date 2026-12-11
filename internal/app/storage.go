package app

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/gateway"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/inbox"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

// Each role gets one budget for opening, migrating, and binding its store
// during Fx graph construction, before lifecycle start deadlines apply.
type databaseStartupTimeout time.Duration

func (d databaseStartupTimeout) context() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Duration(d))
}

type gatewayStore interface {
	gateway.Store
	gateway.DirectStore
	io.Closer
}

func openGatewayStore(ctx context.Context, db config.Database) (gatewayStore, error) {
	switch {
	case db.Server != nil:
		return gatewaystorage.OpenInstalledServer(ctx, *db.Server)
	case db.SQLite != "":
		return gatewaystorage.OpenSQLite(ctx, db.SQLite)
	default:
		return gatewaystorage.OpenServerStore(ctx, db.Driver, db.DSN)
	}
}

type workspaceStore interface {
	workspace.Store
	io.Closer
	SetProvider(context.Context, string) error
}

func openConfiguredWorkspaceStore(ctx context.Context, db config.Database) (workspaceStore, error) {
	if db.SQLite != "" {
		return workspacestorage.OpenSQLite(ctx, db.SQLite)
	}
	return workspacestorage.OpenServerStore(ctx, db.Driver, db.DSN)
}

type inboxStore interface {
	inbox.Store
	io.Closer
}

func openInboxStore(ctx context.Context, db config.Database) (inboxStore, error) {
	switch {
	case db.Server != nil:
		return inboxstorage.OpenInstalledServer(ctx, *db.Server)
	case db.SQLite != "":
		return inboxstorage.OpenSQLite(ctx, db.SQLite)
	default:
		return inboxstorage.OpenServerStore(ctx, db.Driver, db.DSN)
	}
}

func openConfiguredExecutionStore(ctx context.Context, db config.Database) (execution.Store, error) {
	if db.SQLite != "" {
		return executionstorage.OpenSQLiteStore(ctx, db.SQLite)
	}
	return executionstorage.OpenServerStore(ctx, db.Driver, db.DSN)
}

func prepareDatabaseDir(target config.Database) error {
	if target.SQLite == "" {
		return nil
	}
	return os.MkdirAll(filepath.Dir(target.SQLite), 0o700)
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
