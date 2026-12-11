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
}

func roleGraph(roles []Role, modules map[Role]fx.Option, programs runtimePrograms, base ...fx.Option) fx.Option {
	resources := &buildResources{}
	if len(programs) != 0 {
		resources.pending = append(resources.pending, programs.close)
	}
	base = append(base, fx.Supply(resources), fx.ErrorHook(resources),
		fx.Invoke(func(lc fx.Lifecycle) {
			if len(programs) != 0 {
				lc.Append(fx.Hook{OnStop: programs.close})
			}
			resources.useLifecycle(lc)
		}))
	return fx.Options(assembleRoles(roles, modules, base)...)
}

type RoleResources struct {
	fx.In
	Lifecycle fx.Lifecycle
	Resources *buildResources
	Telemetry *telemetry
}

func (a assembly) modules() map[Role]fx.Option {
	return map[Role]fx.Option{
		config.Access: fx.Invoke(a.registerAccess),
		Gateway:       a.gatewayModule(), Workspace: a.workspaceModule(), Inbox: a.inboxModule(), Execution: a.executionModule(),
	}
}
