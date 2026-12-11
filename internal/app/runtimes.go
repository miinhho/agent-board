package app

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/toolruntime"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"go.uber.org/fx"
)

type activatedRuntime struct {
	policy  *gateway.CommandPolicy
	program *toolruntime.Program
}

type runtimePrograms []activatedRuntime

func compileRuntimePrograms(ctx context.Context, runtimes []config.RuntimeSpec) (runtimePrograms, error) {
	if len(runtimes) == 0 {
		return nil, nil
	}
	programs := make(runtimePrograms, 0, len(runtimes))
	for _, item := range runtimes {
		program, err := item.Prepared.Activate(ctx)
		if err != nil {
			return nil, errors.Join(err, programs.close(ctx))
		}
		programs = append(programs, activatedRuntime{policy: item.CommandPolicy, program: program})
	}
	return programs, nil
}

func (p runtimePrograms) close(ctx context.Context) error {
	var err error
	for _, item := range p {
		err = errors.Join(err, item.program.Close(ctx))
	}
	return err
}

func (p runtimePrograms) router(workspaceRoutes int, liveDispatch bool) *gateway.CommandRouter {
	router := gateway.NewCommandRouter(len(p)+workspaceRoutes, liveDispatch)
	for _, item := range p {
		router.BindRuntime(item.policy, item.program)
	}
	return router
}

func newWorkspaceCommands(service *workspace.Service, commands map[gateway.CommandTarget]config.WorkspaceCommand) *workspace.ApprovedCommands {
	var installed map[workspace.ApprovedCommandTarget]workspace.ApprovedCommand
	if len(commands) != 0 {
		installed = make(map[workspace.ApprovedCommandTarget]workspace.ApprovedCommand, len(commands))
		for target, command := range commands {
			installed[workspace.ApprovedCommandTarget(target)] = workspace.ApprovedCommand{Definition: command.Process, Policy: command.CommandPolicy}
		}
	}
	return workspace.NewApprovedCommands(service, installed)
}

type commandRouterInputs struct {
	fx.In
	Lifecycle fx.Lifecycle
	Resources *buildResources
	Telemetry *telemetry
	Local     *workspace.ApprovedCommands `optional:"true"`
}

func newCommandRouter(in commandRouterInputs, settings config.Settings, programs runtimePrograms) (*gateway.CommandRouter, error) {
	local := len(settings.WorkspaceCommands)
	if in.Local == nil {
		local = 0
	}
	router := programs.router(local+len(settings.RemoteCommands), false)
	workloads := gateway.CommandWorkloads{Namespaces: settings.Identity, Lookup: func(namespace string) (string, string) {
		worker := settings.GatewayRoutes.CommandWorkloads[namespace]
		return worker.SubjectID, worker.Token
	}}
	if in.Local != nil {
		for _, command := range settings.WorkspaceCommands {
			router.BindWorkspace(command.CommandPolicy, in.Local, workloads)
		}
	}
	connections := make(map[string]*grpctransport.ApprovedCommandClient)
	for _, item := range settings.RemoteCommands {
		client := connections[item.Address]
		if client == nil {
			conn, err := dialService(item.Address, in.Telemetry.dialOptions()...)
			if err != nil {
				return nil, err
			}
			in.Resources.own(in.Lifecycle, func(context.Context) error { return conn.Close() })
			client = grpctransport.NewApprovedCommandClient(conn, settings.CommandDelegation)
			connections[item.Address] = client
		}
		router.BindRemoteWorkspace(item.CommandPolicy, workloads, client, item.Timeout)
	}
	return router, nil
}

func newInstalledCommandRouter(local *workspace.ApprovedCommands, commands map[gateway.CommandTarget]config.WorkspaceCommand, approvals map[gateway.CommandApprovalKey]struct{}, programs runtimePrograms) *gateway.CommandRouter {
	router := programs.router(len(approvals), true)
	if local != nil {
		router.BindApprovedWorkspace(local, approvals, func(target gateway.CommandTarget) *gateway.CommandPolicy { return commands[target].CommandPolicy })
	}
	return router
}
