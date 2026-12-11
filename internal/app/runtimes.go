package app

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/workspace"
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

func (p runtimePrograms) router(workspaceRoutes int) *gateway.CommandRouter {
	router := gateway.NewCommandRouter(len(p)+workspaceRoutes, true)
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

func newInstalledCommandRouter(local *workspace.ApprovedCommands, commands map[gateway.CommandTarget]config.WorkspaceCommand, approvals map[gateway.CommandApprovalKey]struct{}, programs runtimePrograms) *gateway.CommandRouter {
	router := programs.router(len(approvals))
	if local != nil {
		router.BindApprovedWorkspace(local, approvals, func(target gateway.CommandTarget) *gateway.CommandPolicy { return commands[target].CommandPolicy })
	}
	return router
}
