package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/workspace"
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

// Resolve storage only when building the role that owns it. A server-only
// deployment need not mount or create any local database directory.
func (s serviceSettings) storage(role Role, db *databaseSettings) (driver, address string, err error) {
	if db != nil {
		switch db.Driver {
		case "mysql", "postgres":
			if strings.TrimSpace(db.DSN) == "" {
				return "", "", fmt.Errorf("%s.database requires a DSN for %s", role, db.Driver)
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
	if err := os.MkdirAll(s.DataDir, 0o700); err != nil {
		return "", "", err
	}
	return "sqlite", s.database(string(role)), nil
}

type gatewayStore interface {
	gateway.Store
	io.Closer
}

func (s serviceSettings) openGatewayStore(ctx context.Context) (gatewayStore, error) {
	driver, address, err := s.storage(Gateway, s.Gateway.Database)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		return gateway.OpenSQLite(ctx, address)
	}
	return gateway.OpenServerStore(ctx, driver, address)
}

type workspaceStore interface {
	workspace.Store
	io.Closer
	SetProvider(context.Context, string) error
}

func (s serviceSettings) openWorkspaceStore(ctx context.Context) (workspaceStore, error) {
	driver, address, err := s.storage(Workspace, s.Workspace.Database)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		return workspace.OpenSQLite(ctx, address)
	}
	return workspace.OpenServerStore(ctx, driver, address)
}

type inboxStore interface {
	inbox.Store
	io.Closer
}

func (s serviceSettings) openInboxStore(ctx context.Context) (inboxStore, error) {
	driver, address, err := s.storage(Inbox, s.Inbox.Database)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		return inbox.OpenSQLite(ctx, address)
	}
	return inbox.OpenServerStore(ctx, driver, address)
}

func (s serviceSettings) openExecutionService(ctx context.Context, cfg execution.Config) (*execution.Service, error) {
	driver, address, err := s.storage(Execution, s.Execution.Database)
	if err != nil {
		return nil, err
	}
	if driver == "sqlite" {
		cfg.Path = address
		return execution.Open(ctx, cfg)
	}
	store, err := execution.OpenServerStore(ctx, driver, address)
	if err != nil {
		return nil, err
	}
	service, err := execution.NewService(store, cfg)
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return service, nil
}
