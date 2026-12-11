package app

import (
	"context"
	"time"

	"github.com/miinhho/agent-board/internal/app/config"
	"go.uber.org/fx"
)

// assembly describes the ingress and policy mode of a single role graph. An
// installed deployment has already reserved its sockets before construction.
type assembly struct {
	plan       config.Deployment
	createDirs bool
	configured config.Settings
	managed    *config.ManagedServices
	sockets    *manifestSockets
	open       context.Context
	programs   runtimePrograms
}

func roleGraph(roles []Role, modules map[Role]fx.Option, programs runtimePrograms, base ...fx.Option) fx.Option {
	resources := &buildResources{}
	if len(programs) != 0 {
		resources.pending = append(resources.pending, programs.close)
	}
	base = append(base, fx.Supply(resources, databaseStartupTimeout(10*time.Second)), fx.ErrorHook(resources),
		fx.Invoke(func(lc fx.Lifecycle) {
			if len(programs) != 0 {
				lc.Append(fx.Hook{OnStop: programs.close})
			}
			resources.useLifecycle(lc)
		}))
	return fx.Options(assembleRoles(roles, modules, base)...)
}

func (a assembly) database(role Role) (config.Database, error) {
	db := a.plan.Databases[role]
	if a.createDirs {
		if err := prepareDatabaseDir(db); err != nil {
			return config.Database{}, err
		}
	}
	return db, nil
}

func (a assembly) opening(timeout databaseStartupTimeout) (context.Context, context.CancelFunc) {
	if a.open != nil {
		return a.open, func() {}
	}
	return timeout.context()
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
	if a.managed != nil {
		modules[config.Access] = fx.Invoke(a.registerAccess)
	}
	return modules
}
