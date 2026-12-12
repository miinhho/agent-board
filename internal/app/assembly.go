package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/app/config"
	"go.uber.org/fx"
)

// assembly describes the ingress and policy mode of a single role graph. An
// installed deployment has already reserved its sockets before construction.
type assembly struct {
	plan     config.Deployment
	managed  *config.ManagedServices
	sockets  *manifestSockets
	open     context.Context
	programs runtimePrograms
	// exclusiveDispatch requires the Execution SQLite guard held by serveManifest.
	exclusiveDispatch bool
}

type RoleResources struct {
	fx.In
	Resources *buildResources
	Telemetry *telemetry
}

func (a assembly) modules() map[Role]fx.Option {
	return map[Role]fx.Option{
		config.Access: fx.Invoke(a.registerAccess),
		Gateway:       a.gatewayModule(), Workspace: a.workspaceModule(), Inbox: a.inboxModule(), Execution: a.executionModule(),
	}
}
