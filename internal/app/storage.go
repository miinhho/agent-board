package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/execution"
	executionstorage "github.com/miinhho/agent-board/internal/execution/storage"
	"github.com/miinhho/agent-board/internal/gateway"
	gatewaystorage "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/inbox"
	inboxstorage "github.com/miinhho/agent-board/internal/inbox/storage"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
	workspacestorage "github.com/miinhho/agent-board/internal/workspace/storage"
)

// Each role gets one budget for opening, migrating, and binding its store
// during Fx graph construction, before lifecycle start deadlines apply.
type databaseStartupTimeout time.Duration

func (d databaseStartupTimeout) context() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), time.Duration(d))
}

type databaseSettings struct {
	Driver string `json:"driver"`
	DSN    string `json:"dsn,omitempty"`
}

// Resolve only selected roles without touching database files.
func (s serviceSettings) storage(role Role, db *databaseSettings) (driver, address string, err error) {
	if db != nil {
		switch db.Driver {
		case "mysql", "postgres":
			if err := serverdb.ValidateDSN(db.Driver, db.DSN); err != nil {
				return "", "", fmt.Errorf("%s.database: %w", role, err)
			}
			return db.Driver, db.DSN, nil
		case "sqlite":
			if db.DSN != "" {
				return "", "", fmt.Errorf("%s.database: SQLite uses data_dir, not a DSN", role)
			}
		default:
			return "", "", fmt.Errorf("%s.database.driver must be sqlite, mysql or postgres", role)
		}
	}
	if s.DataDir == "" {
		return "", "", fmt.Errorf("%s requires data_dir for SQLite", role)
	}
	return "sqlite", s.database(string(role)), nil
}

type gatewayStore interface {
	gateway.Store
	io.Closer
}

func (s resolvedSettings) openGatewayStore(ctx context.Context) (gatewayStore, error) {
	driver, address, err := s.target(Gateway)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		return gatewaystorage.OpenSQLite(ctx, address)
	}
	return gatewaystorage.OpenServerStore(ctx, driver, address)
}

type workspaceStore interface {
	workspace.Store
	io.Closer
	SetProvider(context.Context, string) error
}

func (s resolvedSettings) openWorkspaceStore(ctx context.Context) (workspaceStore, error) {
	driver, address, err := s.target(Workspace)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		return workspacestorage.OpenSQLite(ctx, address)
	}
	return workspacestorage.OpenServerStore(ctx, driver, address)
}

type inboxStore interface {
	inbox.Store
	io.Closer
}

func (s resolvedSettings) openInboxStore(ctx context.Context) (inboxStore, error) {
	driver, address, err := s.target(Inbox)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		return inboxstorage.OpenSQLite(ctx, address)
	}
	return inboxstorage.OpenServerStore(ctx, driver, address)
}

func (s resolvedSettings) openExecutionService(ctx context.Context, cfg execution.Config) (*execution.Service, error) {
	driver, address, err := s.target(Execution)
	if err != nil {
		return nil, err
	}
	var store execution.Store
	if driver == "sqlite" {
		store, err = executionstorage.OpenSQLiteStore(ctx, address)
	} else {
		store, err = executionstorage.OpenServerStore(ctx, driver, address)
	}
	if err != nil {
		return nil, err
	}
	service, err := execution.NewService(store, cfg)
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return service, nil
}

func (s resolvedSettings) target(role Role) (string, string, error) {
	target := s.storage[role]
	if target.driver == "sqlite" {
		if err := os.MkdirAll(filepath.Dir(target.address), 0o700); err != nil {
			return "", "", err
		}
	}
	return target.driver, target.address, nil
}

func openInstalledAccess(ctx context.Context, db bootstrapDatabaseReady, authority string) (*access.Store, error) {
	if db.server != nil {
		return accessstorage.OpenInstalledServer(ctx, *db.server, authority)
	}
	return accessstorage.OpenInstalledSQLite(ctx, db.sqlite, authority)
}

// TransferAccess copies a stopped SQLite authority into the fresh server
// database selected by a validated deployment manifest.
func TransferAccess(ctx context.Context, source, manifest string) string {
	ready, err := prepareDeployment(manifest)
	if err != nil {
		return bootstrapFailureCategory(err)
	}
	target := ready.databases[bootstrapAccessRole].server
	if target == nil {
		return "access-server-database-required"
	}
	if err := accessstorage.TransferSQLite(ctx, source, ready.access.authorityID, *target); err != nil {
		return "authority-transfer-failed"
	}
	return ""
}

func openInstalledInbox(ctx context.Context, db bootstrapDatabaseReady) (inboxStore, error) {
	if db.server != nil {
		return inboxstorage.OpenInstalledServer(ctx, *db.server)
	}
	return inboxstorage.OpenSQLite(ctx, db.sqlite)
}

type installedWorkspaceStore interface {
	workspace.PolicyStore
	workspaceStore
}

func openInstalledWorkspace(ctx context.Context, db bootstrapDatabaseReady) (installedWorkspaceStore, error) {
	if db.server != nil {
		return workspacestorage.OpenInstalledServer(ctx, *db.server)
	}
	return workspacestorage.OpenSQLiteWithCreatePolicy(ctx, db.sqlite)
}

func openInstalledExecution(ctx context.Context, db bootstrapDatabaseReady) (*executionstorage.WorkloadAssignmentStore, error) {
	if db.server != nil {
		return executionstorage.OpenInstalledServer(ctx, *db.server)
	}
	return executionstorage.OpenInstalledSQLite(ctx, db.sqlite)
}

type installedGatewayStore interface {
	gateway.DirectStore
	io.Closer
}

func openInstalledGateway(ctx context.Context, db bootstrapDatabaseReady) (installedGatewayStore, error) {
	if db.server != nil {
		return gatewaystorage.OpenInstalledServer(ctx, *db.server)
	}
	return gatewaystorage.OpenSQLite(ctx, db.sqlite)
}
