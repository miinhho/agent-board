package app

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	"github.com/miinhho/agent-board/internal/workspace"
)

type activatedRuntime struct {
	route   config.RegisteredRoute
	program catalog.Program
}

type runtimePrograms []activatedRuntime

func compileRuntimePrograms(ctx context.Context, runtimes []config.RuntimeSpec, activate catalog.Activator) (runtimePrograms, error) {
	if len(runtimes) == 0 {
		return nil, nil
	}
	if activate == nil {
		return nil, errManifestRuntime
	}
	programs := make(runtimePrograms, 0, len(runtimes))
	for _, item := range runtimes {
		program, err := activate(ctx, item.Prepared, nil)
		if err != nil {
			return nil, errors.Join(err, programs.close(ctx))
		}
		programs = append(programs, activatedRuntime{route: item.RegisteredRoute, program: program})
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

func (p runtimePrograms) workspaceCommands() (*workspace.RegisteredCommands, error) {
	if len(p) == 0 {
		return nil, nil
	}
	runtimes := make(map[command.RegisteredPin]workspace.RegisteredRuntime, len(p))
	for _, item := range p {
		binding, policy := item.program.Binding(), item.route.Policy
		runtimes[item.route.Pin] = workspace.RegisteredRuntime{
			Permits: func(actor identity.Actor) bool {
				return policy.Permits(actor) && item.program.Permits(binding, actor)
			},
			Invoke: func(ctx context.Context, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
				if !policy.InputAllowed(input) {
					return nil, command.ErrInvalidCommandInput
				}
				result, err := item.program.Invoke(ctx, binding, actor, input)
				if err == nil && !policy.OutputAllowed(result) {
					return nil, command.ErrInvalidCommandOutput
				}
				return result, err
			},
		}
	}
	return workspace.NewRegisteredCommands(runtimes, 16, 4, 5*time.Minute)
}

type invokeRegisteredRuntime func(context.Context, identity.Actor, string, command.RegisteredPin, json.RawMessage) (json.RawMessage, error)

func bindRegisteredRoute(router *gateway.CommandRouter, route config.RegisteredRoute, authority string, invoke invokeRegisteredRuntime) {
	pin := route.Pin
	approval := gateway.CommandApprovalKey{
		Namespace: pin.Namespace,
		Binding: gateway.CommandBinding{
			Target:             gateway.CommandTarget{ID: pin.CommandID, Revision: pin.CommandRevision},
			CapabilityID:       pin.CapabilityID,
			CapabilityRevision: pin.CapabilityRevision,
		},
	}
	router.BindRuntime(route.Policy, gateway.RegisteredRuntime{
		Approval: approval, Mode: pin.Mode, ArtifactSHA256: pin.Digest, Permits: route.Permits,
		Invoke: func(ctx context.Context, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
			origin, ok := ctx.Value(registeredRuntimeOriginKey{}).(access.Admission)
			if !ok || origin.Namespace != actor.Namespace || origin.Principal != actor.Principal ||
				origin.AuthorityID != authority || origin.CredentialID == "" {
				return nil, gateway.ErrNotFound
			}
			result, err := invoke(ctx, actor, origin.CredentialID, pin, input)
			if errors.Is(err, command.ErrRegisteredDenied) {
				return nil, gateway.ErrNotFound
			}
			return result, err
		},
	})
}

func invokeJoinedRegisteredRuntime(runtime *workspace.RegisteredCommands) invokeRegisteredRuntime {
	return func(ctx context.Context, actor identity.Actor, _ string, pin command.RegisteredPin, input json.RawMessage) (json.RawMessage, error) {
		return runtime.Invoke(ctx, actor, pin, input, func(ctx context.Context) error {
			admit := gateway.DispatchAdmissionFrom(ctx)
			if admit == nil {
				return command.ErrRegisteredDenied
			}
			err := admit(ctx, false)
			if errors.Is(err, gateway.ErrForbidden) {
				return command.ErrRegisteredDenied
			}
			return err
		})
	}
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

func newInstalledCommandRouter(local *workspace.ApprovedCommands, commands map[gateway.CommandTarget]config.WorkspaceCommand, approvals map[gateway.CommandApprovalKey]struct{}, capacity int) *gateway.CommandRouter {
	router := gateway.NewCommandRouter(capacity+len(approvals), true)
	if local != nil {
		router.BindApprovedWorkspace(LocalWorkspaceCommands{ApprovedCommands: local}, approvals, func(target gateway.CommandTarget) *gateway.CommandPolicy {
			return commands[target].CommandPolicy
		})
	}
	return router
}
