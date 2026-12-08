package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/workspace"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	maxCommandInput         = 64 << 10
	maxCommandOutput        = 256 << 10 // Text and structured MCP results both JSON-escape this output.
	commandDelegationHeader = "agent-board-command-delegation"
)

type approvedCommandPolicy struct {
	ID           string          `json:"id"`
	Revision     string          `json:"revision"`
	Tenants      []string        `json:"tenants"`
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

func compileCommandPolicy(cfg approvedCommandPolicy) (*commandPolicy, error) {
	if gateway.ValidateID(cfg.ID) != nil || gateway.ValidateID(cfg.Revision) != nil || len(cfg.Tenants) == 0 {
		return nil, errors.New("approved command requires an ID, revision, and allowed tenants")
	}
	p := &commandPolicy{
		target:     gateway.CommandTarget{ID: cfg.ID, Revision: cfg.Revision},
		allowed:    make(map[string]struct{}, len(cfg.Tenants)),
		definition: gateway.Definition{Description: cfg.Description, InputSchema: cfg.InputSchema, OutputSchema: cfg.OutputSchema},
	}
	for _, tenant := range cfg.Tenants {
		if tenant == "" {
			return nil, errors.New("approved command tenant cannot be empty")
		}
		p.allowed[tenant] = struct{}{}
	}
	var err error
	if p.input, err = gateway.CompileObjectSchema(cfg.InputSchema); err != nil {
		return nil, fmt.Errorf("command %s input schema: %w", cfg.ID, err)
	}
	if p.output, err = gateway.CompileObjectSchema(cfg.OutputSchema); err != nil {
		return nil, fmt.Errorf("command %s output schema: %w", cfg.ID, err)
	}
	return p, nil
}

func (p *commandPolicy) permits(actor identity.Principal) bool {
	_, allowed := p.allowed[actor.TenantID]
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
	commands   map[gateway.CommandTarget]workspaceCommand
}

func newWorkspaceCommands(svc *workspace.Service, cfg []workspaceCommandSettings, delegation *auth.Delegation) (*workspaceCommands, error) {
	commands := &workspaceCommands{svc: svc, delegation: delegation, commands: make(map[gateway.CommandTarget]workspaceCommand, len(cfg))}
	for _, item := range cfg {
		policy, err := compileCommandPolicy(item.Policy)
		if err != nil {
			return nil, err
		}
		if _, duplicate := commands.commands[policy.target]; duplicate {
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
		commands.commands[policy.target] = workspaceCommand{commandPolicy: policy, definition: def}
	}
	return commands, nil
}

func (r *workspaceCommands) invoke(ctx context.Context, actor identity.Principal, target gateway.CommandTarget, input json.RawMessage) (json.RawMessage, error) {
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
	actor, err := actorFrom(ctx)
	if err != nil {
		return nil, err
	}
	id, revision := req.GetCommandId(), req.GetRevision()
	tokens := metadata.ValueFromIncomingContext(ctx, commandDelegationHeader)
	if r.delegation == nil || len(tokens) != 1 {
		return nil, status.Error(codes.PermissionDenied, "approved command delegation required")
	}
	owner, err := r.delegation.VerifyCommand(tokens[0], actor, id, revision, time.Now())
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, auth.ErrDelegation.Error())
	}
	result, err := r.invoke(ctx, owner, gateway.CommandTarget{ID: id, Revision: revision}, req.GetArgumentsJson())
	if err != nil {
		return nil, publicError(err,
			errorCode{gateway.ErrNotFound, codes.NotFound}, errorCode{gateway.ErrInvalid, codes.InvalidArgument},
			errorCode{workspace.ErrInvalidCommandInput, codes.InvalidArgument}, errorCode{workspace.ErrCommandOutputOverflow, codes.ResourceExhausted},
			errorCode{workspace.ErrCommandNonzeroExit, codes.Aborted}, errorCode{workspace.ErrCommandDeadline, codes.DeadlineExceeded},
			errorCode{workspace.ErrInvalidCommandOutput, codes.DataLoss}, errorCode{workspace.ErrCommandUnavailable, codes.Unavailable})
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
	local      *workspaceCommands
	backends   map[gateway.CommandTarget]commandBackend
	delegation *auth.Delegation
	workloads  map[string]workload
}

type commandRouterInputs struct {
	fx.In
	Lifecycle fx.Lifecycle
	Resources *buildResources
	Telemetry *telemetry
	Local     *workspaceCommands `optional:"true"`
}

func newCommandRouter(in commandRouterInputs, cfg *gatewaySettings, delegation *auth.Delegation) (*commandRouter, error) {
	r := &commandRouter{local: in.Local, delegation: delegation, workloads: cfg.CommandWorkloads}
	if n := len(cfg.Commands) + len(cfg.RegisteredRuntimes); n != 0 {
		r.backends = make(map[gateway.CommandTarget]commandBackend, n)
	}
	if err := r.registerRuntimes(in, cfg); err != nil {
		return nil, err
	}
	if len(cfg.Commands) == 0 {
		return r, nil
	}
	if delegation == nil {
		return nil, errors.New("remote approved commands require command_delegation_secret")
	}
	for tenant, worker := range r.workloads {
		if tenant == "" || worker.SubjectID == "" || auth.ValidateBearerToken(worker.Token) != nil {
			return nil, errors.New("invalid approved command workload")
		}
	}
	connections := make(map[string]workspacev1.ApprovedCommandServiceClient)
	for _, item := range cfg.Commands {
		policy, err := compileCommandPolicy(item.Policy)
		if err != nil {
			return nil, err
		}
		for tenant := range policy.allowed {
			if _, ok := r.workloads[tenant]; !ok {
				return nil, fmt.Errorf("remote command %q lacks an approved workload for tenant %q", policy.target.ID, tenant)
			}
		}
		if _, exists := r.find(policy.target); exists {
			return nil, fmt.Errorf("duplicate approved command target %q", policy.target.ID)
		}
		if item.Address == "" {
			return nil, errors.New("remote approved command requires an address")
		}
		timeout, err := parseConfiguredDuration(item.Timeout, 35*time.Second)
		if err != nil || timeout > 5*time.Minute+5*time.Second {
			return nil, fmt.Errorf("remote command %s timeout must be positive and at most 5m5s", policy.target.ID)
		}
		client := connections[item.Address]
		if client == nil {
			conn, err := dialService(item.Address, in.Telemetry.dialOptions()...)
			if err != nil {
				return nil, err
			}
			in.Resources.own(in.Lifecycle, func(context.Context) error { return conn.Close() })
			client = workspacev1.NewApprovedCommandServiceClient(conn)
			connections[item.Address] = client
		}
		r.backends[policy.target] = commandBackend{commandPolicy: policy, client: client, timeout: timeout}
	}
	return r, nil
}

func (r *commandRouter) find(target gateway.CommandTarget) (commandBackend, bool) {
	if r.local != nil {
		if command, ok := r.local.commands[target]; ok {
			return commandBackend{commandPolicy: command.commandPolicy}, true
		}
	}
	command, ok := r.backends[target]
	return command, ok
}

func (r *commandRouter) permits(actor identity.Principal, binding gateway.CommandBinding) bool {
	command, ok := r.find(binding.Target)
	return ok && command.permitsBinding(actor, binding)
}

func (r *commandRouter) Describe(_ context.Context, actor identity.Principal, binding gateway.CommandBinding) (*gateway.Definition, error) {
	command, ok := r.find(binding.Target)
	if !ok || !command.permitsBinding(actor, binding) {
		return nil, gateway.ErrNotFound
	}
	return &command.definition, nil
}

func (r *commandRouter) Invoke(ctx context.Context, actor identity.Principal, binding gateway.CommandBinding, input json.RawMessage) (*gateway.InvocationResult, error) {
	target := binding.Target
	command, ok := r.find(target)
	if !ok || !command.permitsBinding(actor, binding) {
		return nil, gateway.ErrNotFound
	}
	if !command.inputAllowed(input) {
		return nil, gateway.ErrInvalid
	}
	var result json.RawMessage
	var err error
	if command.program != nil {
		result, err = command.program.Invoke(ctx, runtimeBinding(binding), actor, input)
	} else if command.client == nil {
		result, err = r.local.invoke(ctx, actor, target, input)
	} else {
		ctx, cancel := context.WithTimeout(ctx, command.timeout)
		defer cancel()
		worker := r.workloads[actor.TenantID]
		token, tokenErr := r.delegation.IssueCommand(actor, worker.SubjectID, target.ID, target.Revision, time.Now())
		if tokenErr != nil {
			return nil, gateway.ErrNotFound
		}
		ctx = metadata.AppendToOutgoingContext(outgoingCredential(ctx, worker.Token), commandDelegationHeader, token)
		res, callErr := command.client.InvokeApprovedCommand(ctx, &workspacev1.InvokeApprovedCommandRequest{
			CommandId: target.ID, Revision: target.Revision, ArgumentsJson: input,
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
