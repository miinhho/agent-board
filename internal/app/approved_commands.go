package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/rpcwire"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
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
	workspacev1.UnimplementedApprovedCommandServiceServer
	svc        *workspace.Service
	delegation *auth.Delegation
	policy     identity.Namespaces
	commands   map[gateway.CommandTarget]workspaceCommand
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

func (r *workspaceCommands) invoke(ctx context.Context, actor identity.Actor, target gateway.CommandTarget, input json.RawMessage) (json.RawMessage, error) {
	command, ok := r.commands[target]
	if !ok || !command.permits(actor) {
		return nil, gateway.ErrNotFound
	}
	if !command.inputAllowed(input) {
		return nil, gateway.ErrInvalid
	}
	result, err := r.svc.RunApprovedCommand(ctx, actor, command.definition, input)
	if err == nil && !command.outputAllowed(result) {
		return nil, workspace.ErrInvalidCommandOutput
	}
	return result, err
}

func (r *workspaceCommands) InvokeApprovedCommand(ctx context.Context, req *workspacev1.InvokeApprovedCommandRequest) (*workspacev1.InvokeApprovedCommandResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	id, revision := req.GetCommandId(), req.GetRevision()
	tokens := metadata.ValueFromIncomingContext(ctx, grpctransport.WorkspaceCommandDelegationHeader)
	if r.delegation == nil || len(tokens) != 1 {
		return nil, status.Error(codes.PermissionDenied, "approved command delegation required")
	}
	owner, err := r.delegation.VerifyCommand(tokens[0], actor, id, revision, time.Now())
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, auth.ErrDelegation.Error())
	}
	if err := admitDelegated(r.policy, owner); err != nil {
		return nil, err
	}
	result, err := r.invoke(ctx, owner, gateway.CommandTarget{ID: id, Revision: revision}, req.GetArgumentsJson())
	if err != nil {
		return nil, rpcwire.PublicError(err,
			rpcwire.ErrorCode{Err: gateway.ErrNotFound, Code: codes.NotFound}, rpcwire.ErrorCode{Err: gateway.ErrInvalid, Code: codes.InvalidArgument},
			rpcwire.ErrorCode{Err: workspace.ErrInvalidCommandInput, Code: codes.InvalidArgument}, rpcwire.ErrorCode{Err: workspace.ErrCommandOutputOverflow, Code: codes.ResourceExhausted},
			rpcwire.ErrorCode{Err: workspace.ErrCommandNonzeroExit, Code: codes.Aborted}, rpcwire.ErrorCode{Err: workspace.ErrCommandDeadline, Code: codes.DeadlineExceeded},
			rpcwire.ErrorCode{Err: workspace.ErrInvalidCommandOutput, Code: codes.DataLoss}, rpcwire.ErrorCode{Err: workspace.ErrCommandUnavailable, Code: codes.Unavailable})
	}
	return &workspacev1.InvokeApprovedCommandResponse{ResultJson: result}, nil
}

type commandBackend struct {
	*commandPolicy
	program *toolruntime.Program
	client  workspacev1.ApprovedCommandServiceClient
	timeout time.Duration
}

type commandRouter struct {
	local            *workspaceCommands
	backends         map[gateway.CommandTarget]commandBackend
	delegation       *auth.Delegation
	workloads        map[string]workload
	policy           identity.Namespaces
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

func newCommandRouter(in commandRouterInputs, settings resolvedSettings, programs runtimePrograms) (*commandRouter, error) {
	cfg := settings.Gateway
	r := &commandRouter{
		local: in.Local, delegation: settings.commandDelegation, workloads: cfg.CommandWorkloads, policy: settings.identity,
		backends: programs,
	}
	connections := make(map[string]workspacev1.ApprovedCommandServiceClient)
	for _, item := range settings.remoteCommands {
		client := connections[item.address]
		if client == nil {
			conn, err := dialService(item.address, in.Telemetry.dialOptions()...)
			if err != nil {
				return nil, err
			}
			in.Resources.own(in.Lifecycle, func(context.Context) error { return conn.Close() })
			client = workspacev1.NewApprovedCommandServiceClient(conn)
			connections[item.address] = client
		}
		r.backends[item.target] = commandBackend{commandPolicy: item.commandPolicy, client: client, timeout: item.timeout}
	}
	return r, nil
}

func (r *commandRouter) find(target gateway.CommandTarget) (commandBackend, bool) {
	if r == nil {
		return commandBackend{}, false
	}
	if r.local != nil {
		if command, ok := r.local.commands[target]; ok {
			return commandBackend{commandPolicy: command.commandPolicy}, true
		}
	}
	command, ok := r.backends[target]
	return command, ok
}

func (r *commandRouter) allowed(command commandBackend, actor identity.Actor, binding gateway.CommandBinding) bool {
	if !command.permits(actor) {
		return false
	}
	if command.program != nil {
		return command.program.Permits(runtimeBinding(actor.Namespace, binding), actor)
	}
	_, err := admittedWorker(r.policy, actor, r.workloads[actor.Namespace])
	return err == nil
}

func (r *commandRouter) Permits(actor identity.Actor, binding gateway.CommandBinding) bool {
	command, ok := r.find(binding.Target)
	return ok && r.allowed(command, actor, binding)
}

func (r *commandRouter) Deployment(namespace string, binding gateway.CommandBinding) gateway.CommandDeployment {
	command, ok := r.find(binding.Target)
	if !ok {
		return gateway.CommandDeployment{}
	}
	if _, allowed := command.allowed[namespace]; !allowed {
		return gateway.CommandDeployment{}
	}
	if command.program != nil {
		if !command.program.MatchesBinding(runtimeBinding(namespace, binding)) {
			return gateway.CommandDeployment{}
		}
		mode, digest := command.program.RuntimePin()
		return gateway.CommandDeployment{Kind: gateway.WASMCommandDeployment, Runtime: mode, ArtifactSHA256: digest}
	}
	if command.client != nil {
		return gateway.CommandDeployment{Kind: gateway.RemoteWorkspaceCommandRoute}
	}
	_, digest, _ := strings.Cut(r.local.commands[binding.Target].definition.Image, "@")
	return gateway.CommandDeployment{Kind: gateway.LocalWorkspaceCommandDeployment, WorkspaceImageDigest: digest}
}

func (r *commandRouter) Describe(_ context.Context, actor identity.Actor, binding gateway.CommandBinding) (*gateway.Definition, error) {
	command, ok := r.find(binding.Target)
	if !ok || !r.allowed(command, actor, binding) {
		return nil, gateway.ErrNotFound
	}
	return &command.definition, nil
}

func (r *commandRouter) Invoke(ctx context.Context, actor identity.Actor, binding gateway.CommandBinding, input json.RawMessage) (*gateway.InvocationResult, error) {
	target := binding.Target
	command, ok := r.find(target)
	if !ok || !r.allowed(command, actor, binding) {
		return nil, gateway.ErrNotFound
	}
	if !command.inputAllowed(input) {
		return nil, gateway.ErrInvalid
	}
	var result json.RawMessage
	var err error
	if command.program != nil {
		exact := runtimeBinding(actor.Namespace, binding)
		if r.beforeWASMInvoke != nil {
			r.beforeWASMInvoke(exact)
		}
		result, err = command.program.Invoke(ctx, exact, actor, input)
	} else if command.client == nil {
		result, err = r.local.invoke(ctx, actor, target, input)
	} else {
		ctx, cancel := context.WithTimeout(ctx, command.timeout)
		defer cancel()
		worker := r.workloads[actor.Namespace]
		token, tokenErr := r.delegation.IssueCommand(actor, worker.SubjectID, target.ID, target.Revision, time.Now())
		if tokenErr != nil {
			return nil, gateway.ErrNotFound
		}
		ctx = metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, worker.Token), grpctransport.WorkspaceCommandDelegationHeader, token)
		res, callErr := command.client.InvokeApprovedCommand(ctx, &workspacev1.InvokeApprovedCommandRequest{
			Namespace: actor.Namespace, CommandId: target.ID, Revision: target.Revision, ArgumentsJson: input,
		}, grpc.MaxCallRecvMsgSize(maxCommandOutput+32))
		result, err = res.GetResultJson(), callErr
	}
	if err != nil {
		return commandToolFailure(err)
	}
	if !command.outputAllowed(result) {
		return commandToolFailure(workspace.ErrInvalidCommandOutput)
	}
	return &gateway.InvocationResult{Output: result}, nil
}

func commandToolFailure(err error) (*gateway.InvocationResult, error) {
	var message string
	switch {
	case errors.Is(err, toolruntime.ErrDenied), errors.Is(err, gateway.ErrNotFound), status.Code(err) == codes.NotFound, status.Code(err) == codes.PermissionDenied:
		return nil, gateway.ErrNotFound
	case errors.Is(err, gateway.ErrInvalid), errors.Is(err, workspace.ErrInvalidCommandInput), status.Code(err) == codes.InvalidArgument:
		return nil, gateway.ErrInvalid
	case errors.Is(err, context.Canceled), status.Code(err) == codes.Canceled:
		return nil, context.Canceled
	case errors.Is(err, workspace.ErrCommandDeadline), errors.Is(err, context.DeadlineExceeded), status.Code(err) == codes.DeadlineExceeded:
		message = "approved command exceeded its deadline"
	case errors.Is(err, workspace.ErrCommandNonzeroExit), status.Code(err) == codes.Aborted:
		message = "approved command exited with an error"
	case errors.Is(err, workspace.ErrCommandOutputOverflow), status.Code(err) == codes.ResourceExhausted:
		message = "approved command exceeded its output limit"
	case errors.Is(err, workspace.ErrInvalidCommandOutput), status.Code(err) == codes.DataLoss:
		message = "approved command returned invalid output"
	default:
		message = "approved command unavailable"
	}
	output, err := json.Marshal(message)
	return &gateway.InvocationResult{Output: output, Failed: true}, err
}
