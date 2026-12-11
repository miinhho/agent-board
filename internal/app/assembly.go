package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/app/config"
	"go.uber.org/fx"
)

// assembly describes the ingress and policy mode of a single role graph. An
// installed deployment has already reserved its sockets before construction.
type assembly struct {
	configured resolvedSettings
	installed  *bootstrapReady
	activation *installedComponents
	sockets    *manifestSockets
	open       context.Context
	programs   runtimePrograms
}

func (a assembly) database(role Role) (config.Database, error) {
	if a.installed != nil {
		return a.installed.Databases[role], nil
	}
	return a.configured.prepareDatabase(role)
}

func (a assembly) opening(timeout databaseStartupTimeout) (context.Context, context.CancelFunc) {
	if a.installed != nil {
		return a.open, func() {}
	}
	return timeout.context()
}

func (a assembly) own(in RoleResources, close func(context.Context) error) {
	if a.installed != nil {
		a.activation.own(func() error { return close(context.Background()) })
		return
	}
	in.Resources.own(in.Lifecycle, close)
}

type RoleResources struct {
	fx.In
	Lifecycle fx.Lifecycle
	Resources *buildResources
	Timeout   databaseStartupTimeout
	Telemetry *telemetry
}

func (a assembly) modules() map[Role]fx.Option {
	modules := map[Role]fx.Option{
		Gateway: a.gatewayModule(), Workspace: a.workspaceModule(), Inbox: a.inboxModule(), Execution: a.executionModule(),
	}
	if a.installed != nil {
		modules[bootstrapAccessRole] = fx.Invoke(func(installedPeers) {})
	}
	return modules
}
