package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
	"go.uber.org/fx"
)

const (
	maxCommandInput  = 64 << 10
	maxCommandOutput = 256 << 10 // Text and structured MCP results both JSON-escape this output.
)

type approvedCommandPolicy struct {
	ID           string          `json:"id"`
	Revision     string          `json:"revision"`
	Namespaces   []string        `json:"namespaces"`
	Description  string          `json:"description"`
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
}

type remoteCommandSettings struct {
	Policy  approvedCommandPolicy `json:"policy"`
	Address string                `json:"address"`
	Timeout string                `json:"timeout"`
}

type workspaceCommandSettings struct {
	Policy         approvedCommandPolicy `json:"policy"`
	Image          string                `json:"image"`
	Argv           []string              `json:"argv"`
	Timeout        string                `json:"timeout"`
	MaxInputBytes  int                   `json:"max_input_bytes"`
	MaxOutputBytes int                   `json:"max_output_bytes"`
}

type commandPolicy struct {
	target        gateway.CommandTarget
	allowed       map[string]struct{}
	definition    gateway.Definition
	input, output *jsonschema.Schema
}

func compileCommandPolicy(cfg approvedCommandPolicy, namespaces map[string]namespaceSettings) (*commandPolicy, error) {
	if gateway.ValidateID(cfg.ID) != nil || gateway.ValidateID(cfg.Revision) != nil || len(cfg.Namespaces) == 0 {
		return nil, errors.New("approved command requires an ID, revision, and allowed namespaces")
	}
	p := &commandPolicy{
		target:     gateway.CommandTarget{ID: cfg.ID, Revision: cfg.Revision},
		allowed:    make(map[string]struct{}, len(cfg.Namespaces)),
		definition: gateway.Definition{Description: cfg.Description, InputSchema: cfg.InputSchema, OutputSchema: cfg.OutputSchema},
	}
	for _, name := range cfg.Namespaces {
		_, known := namespaces[name]
		if namespaces == nil {
			known = identity.ValidNamespace(name)
		}
		_, duplicate := p.allowed[name]
		if !known || duplicate {
			return nil, errors.New("approved command namespaces must be configured and unique")
		}
		p.allowed[name] = struct{}{}
	}
	var err error
	if p.input, err = gateway.CompileObjectSchema(cfg.InputSchema); err != nil {
		return nil, errors.New("invalid approved command input schema")
	}
	if p.output, err = gateway.CompileObjectSchema(cfg.OutputSchema); err != nil {
		return nil, errors.New("invalid approved command output schema")
	}
	return p, nil
}

func (p *commandPolicy) permits(actor identity.Actor) bool {
	_, allowed := p.allowed[actor.Namespace]
	return allowed && actor.Kind == identity.User && actor.SubjectID != ""
}

func (p *commandPolicy) inputAllowed(raw json.RawMessage) bool {
	return workspace.ValidateApprovedCommandInput(raw, maxCommandInput) == nil && gateway.MatchesObject(p.input, raw)
}

func (p *commandPolicy) outputAllowed(raw json.RawMessage) bool {
	return workspace.ValidateApprovedCommandInput(raw, maxCommandOutput) == nil && gateway.MatchesObject(p.output, raw)
}

type workspaceCommand struct {
	*commandPolicy
	definition workspace.ApprovedCommandDefinition
}

type workspaceCommands struct {
	svc      *workspace.Service
	commands map[gateway.CommandTarget]workspaceCommand
}

func newWorkspaceCommands(service *workspace.Service, commands map[gateway.CommandTarget]workspaceCommand) *workspaceCommands {
	return &workspaceCommands{svc: service, commands: commands}
}

func compileWorkspaceCommands(cfg []workspaceCommandSettings, namespaces map[string]namespaceSettings) (map[gateway.CommandTarget]workspaceCommand, error) {
	commands := make(map[gateway.CommandTarget]workspaceCommand, len(cfg))
	for _, item := range cfg {
		policy, err := compileCommandPolicy(item.Policy, namespaces)
		if err != nil {
			return nil, err
		}
		if _, duplicate := commands[policy.target]; duplicate {
			return nil, fmt.Errorf("duplicate isolated command %q", policy.target.ID)
		}
		timeout, err := parseConfiguredDuration(item.Timeout, 30*time.Second)
		if err != nil {
			return nil, fmt.Errorf("command %s timeout: %w", policy.target.ID, err)
		}
		if item.MaxInputBytes == 0 {
			item.MaxInputBytes = maxCommandInput
		}
		if item.MaxOutputBytes == 0 {
			item.MaxOutputBytes = maxCommandOutput
		}
		if item.MaxOutputBytes > maxCommandOutput {
			return nil, fmt.Errorf("isolated command %s output limit exceeds %d bytes", policy.target.ID, maxCommandOutput)
		}
		def := workspace.ApprovedCommandDefinition{Image: item.Image, Argv: item.Argv, Timeout: timeout, MaxInputBytes: item.MaxInputBytes, MaxOutputBytes: item.MaxOutputBytes}
		if err := def.Validate(); err != nil {
			return nil, fmt.Errorf("isolated command %s: %w", policy.target.ID, err)
		}
		commands[policy.target] = workspaceCommand{commandPolicy: policy, definition: def}
	}
	return commands, nil
}

func (r *workspaceCommands) invoke(ctx context.Context, actor identity.Actor, id, revision string, input json.RawMessage) (json.RawMessage, error) {
	command, ok := r.commands[gateway.CommandTarget{ID: id, Revision: revision}]
	if !ok {
		return nil, workspace.ErrNotFound
	}
	return command.invoke(ctx, r.svc, actor, input)
}

func (c workspaceCommand) invoke(ctx context.Context, svc *workspace.Service, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
	return svc.InvokeApprovedCommand(ctx, actor, workspace.ApprovedCommand{
		Definition: c.definition, Permits: c.permits, InputAllowed: c.inputAllowed, OutputAllowed: c.outputAllowed,
	}, input)
}

type commandBackend struct {
	*commandPolicy
	program *toolruntime.Program
}

type commandApprovalKey struct {
	namespace string
	binding   gateway.CommandBinding
}

type commandRouter struct {
	*gateway.CommandRouter
	beforeWASMInvoke func(toolruntime.Binding)
}

type commandRouterInputs struct {
	fx.In
	Lifecycle fx.Lifecycle
	Resources *buildResources
	Telemetry *telemetry
	Local     *workspaceCommands `optional:"true"`
}

type resolvedRemoteCommand struct {
	*commandPolicy
	address string
	timeout time.Duration
}

func (p *commandPolicy) route(deployment gateway.CommandDeployment) *gateway.CommandRoute {
	return &gateway.CommandRoute{
		Definition: p.definition, Namespaces: p.allowed, Deployment: deployment,
		InputAllowed: p.inputAllowed, OutputAllowed: p.outputAllowed,
	}
}

func newCommandRouter(in commandRouterInputs, settings resolvedSettings, programs runtimePrograms) (*commandRouter, error) {
	r := new(commandRouter)
	localCount := 0
	if in.Local != nil {
		localCount = len(in.Local.commands)
	}
	routes := make(map[gateway.CommandTarget]*gateway.CommandRoute, len(programs)+localCount+len(settings.remoteCommands))
	r.addRuntimeRoutes(routes, programs)
	workloads := settings.Gateway.CommandWorkloads
	identityPolicy := settings.identity
	admit := func(actor identity.Actor, _ gateway.CommandBinding) bool {
		_, err := admittedWorker(identityPolicy, actor, workloads[actor.Namespace])
		return err == nil
	}
	if in.Local != nil {
		for target, command := range in.Local.commands {
			routes[target] = workspaceCommandRoute(in.Local.svc, command, nil, admit)
		}
	}
	connections := make(map[string]*grpctransport.ApprovedCommandClient)
	for _, item := range settings.remoteCommands {
		client := connections[item.address]
		if client == nil {
			conn, err := dialService(item.address, in.Telemetry.dialOptions()...)
			if err != nil {
				return nil, err
			}
			in.Resources.own(in.Lifecycle, func(context.Context) error { return conn.Close() })
			client = grpctransport.NewApprovedCommandClient(conn, settings.commandDelegation)
			connections[item.address] = client
		}
		route := item.route(gateway.CommandDeployment{Kind: gateway.RemoteWorkspaceCommandRoute})
		route.Admit = admit
		route.Dispatch = func(ctx context.Context, actor identity.Actor, binding gateway.CommandBinding, input json.RawMessage) (json.RawMessage, error) {
			worker := workloads[actor.Namespace]
			return client.Invoke(ctx, actor, worker.SubjectID, worker.Token, binding.Target, input, item.timeout, maxCommandOutput)
		}
		routes[item.target] = route
	}
	r.CommandRouter = gateway.NewCommandRouter(routes, false)
	return r, nil
}

func newInstalledCommandRouter(service *workspace.Service, config *bootstrapWorkspaceReady, approvals map[commandApprovalKey]struct{}, programs runtimePrograms) *commandRouter {
	r := new(commandRouter)
	routes := make(map[gateway.CommandTarget]*gateway.CommandRoute, len(programs)+len(approvals))
	r.addRuntimeRoutes(routes, programs)
	if service != nil && config != nil && len(approvals) != 0 {
		match := func(namespace string, binding gateway.CommandBinding) bool {
			_, ok := approvals[commandApprovalKey{namespace: namespace, binding: binding}]
			return ok
		}
		for key := range approvals {
			target := key.binding.Target
			if _, compiled := routes[target]; !compiled {
				if command, ok := config.commands[target]; ok {
					routes[target] = workspaceCommandRoute(service, command, match, nil)
				}
			}
		}
	}
	r.CommandRouter = gateway.NewCommandRouter(routes, true)
	return r
}

func (r *commandRouter) addRuntimeRoutes(routes map[gateway.CommandTarget]*gateway.CommandRoute, programs runtimePrograms) {
	for target, command := range programs {
		program := command.program
		mode, digest := program.RuntimePin()
		route := command.route(gateway.CommandDeployment{Kind: gateway.WASMCommandDeployment, Runtime: mode, ArtifactSHA256: digest})
		route.Match = func(namespace string, binding gateway.CommandBinding) bool {
			return program.MatchesBinding(runtimeBinding(namespace, binding))
		}
		route.Admit = func(actor identity.Actor, binding gateway.CommandBinding) bool {
			return program.Permits(runtimeBinding(actor.Namespace, binding), actor)
		}
		route.Dispatch = func(ctx context.Context, actor identity.Actor, binding gateway.CommandBinding, input json.RawMessage) (json.RawMessage, error) {
			exact := runtimeBinding(actor.Namespace, binding)
			if r.beforeWASMInvoke != nil {
				r.beforeWASMInvoke(exact)
			}
			result, err := program.Invoke(ctx, exact, actor, input)
			if errors.Is(err, toolruntime.ErrDenied) {
				return nil, gateway.ErrNotFound
			}
			return result, workspaceCommandFailure(err)
		}
		routes[target] = route
	}
}

func workspaceCommandRoute(service *workspace.Service, command workspaceCommand, match func(string, gateway.CommandBinding) bool, admit func(identity.Actor, gateway.CommandBinding) bool) *gateway.CommandRoute {
	_, digest, _ := strings.Cut(command.definition.Image, "@")
	route := command.route(gateway.CommandDeployment{Kind: gateway.LocalWorkspaceCommandDeployment, WorkspaceImageDigest: digest})
	route.Match, route.Admit = match, admit
	route.Dispatch = func(ctx context.Context, actor identity.Actor, _ gateway.CommandBinding, input json.RawMessage) (json.RawMessage, error) {
		result, err := command.invoke(ctx, service, actor, input)
		return result, workspaceCommandFailure(err)
	}
	return route
}

func workspaceCommandFailure(err error) error {
	switch {
	case errors.Is(err, workspace.ErrNotFound):
		return gateway.ErrNotFound
	case errors.Is(err, workspace.ErrInvalidCommandInput):
		return gateway.ErrInvalid
	case errors.Is(err, workspace.ErrCommandDeadline):
		return context.DeadlineExceeded
	case errors.Is(err, workspace.ErrCommandNonzeroExit):
		return gateway.ErrCommandExit
	case errors.Is(err, workspace.ErrCommandOutputOverflow):
		return gateway.ErrCommandOverflow
	case errors.Is(err, workspace.ErrInvalidCommandOutput):
		return gateway.ErrCommandOutput
	default:
		return err
	}
}
