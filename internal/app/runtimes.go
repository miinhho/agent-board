package app

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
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
		BindRegisteredRuntime(router, item.policy, item.program)
	}
	return router
}

// BindRegisteredRuntime binds an activated program to its exact published revision.
func BindRegisteredRuntime(router *gateway.CommandRouter, policy *gateway.CommandPolicy, program *toolruntime.Program) {
	pin := program.Binding()
	approval := gateway.CommandApprovalKey{
		Namespace: pin.Namespace,
		Binding: gateway.CommandBinding{
			Target:             gateway.CommandTarget{ID: pin.CommandID, Revision: pin.CommandRevision},
			CapabilityID:       pin.CapabilityID,
			CapabilityRevision: pin.CapabilityRevision,
		},
	}
	mode, digest := program.RuntimePin()
	router.BindRuntime(policy, gateway.RegisteredRuntime{
		Approval: approval, Mode: mode, ArtifactSHA256: digest,
		Permits: func(actor identity.Actor) bool { return program.Permits(pin, actor) },
		Invoke: func(ctx context.Context, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
			result, err := program.Invoke(ctx, pin, actor, input)
			if errors.Is(err, toolruntime.ErrDenied) {
				return nil, gateway.ErrNotFound
			}
			return result, err
		},
	})
}

// LocalWorkspaceCommands adapts Workspace outcomes only on the local Gateway route.
type LocalWorkspaceCommands struct {
	*workspace.ApprovedCommands
}

func (c LocalWorkspaceCommands) Invoke(ctx context.Context, actor identity.Actor, id, revision string, input json.RawMessage) (json.RawMessage, error) {
	result, err := c.ApprovedCommands.Invoke(ctx, actor, id, revision, input)
	switch {
	case errors.Is(err, workspace.ErrNotFound):
		return nil, gateway.ErrNotFound
	case errors.Is(err, command.ErrInvalidCommandInput):
		return nil, gateway.ErrInvalid
	case errors.Is(err, context.Canceled):
		return nil, context.Canceled
	case errors.Is(err, workspace.ErrCommandDeadline):
		return nil, context.DeadlineExceeded
	case errors.Is(err, workspace.ErrCommandNonzeroExit):
		return nil, gateway.ErrCommandExit
	case errors.Is(err, workspace.ErrCommandOutputOverflow):
		return nil, gateway.ErrCommandOverflow
	case errors.Is(err, workspace.ErrInvalidCommandOutput):
		return nil, gateway.ErrCommandOutput
	default:
		return result, err
	}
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
		router.BindApprovedWorkspace(LocalWorkspaceCommands{ApprovedCommands: local}, approvals, func(target gateway.CommandTarget) *gateway.CommandPolicy {
			return commands[target].CommandPolicy
		})
	}
	return router
}
