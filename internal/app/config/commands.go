package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/workspace"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	maxCommandInput  = 64 << 10
	MaxCommandOutput = 256 << 10 // Text and structured MCP results both JSON-escape this output.
)

type ApprovedCommandPolicy struct {
	ID           string          `json:"id"`
	Revision     string          `json:"revision"`
	Namespaces   []string        `json:"namespaces"`
	Description  string          `json:"description"`
	InputSchema  json.RawMessage `json:"input_schema"`
	OutputSchema json.RawMessage `json:"output_schema"`
}

type RemoteCommandSettings struct {
	Policy  ApprovedCommandPolicy `json:"policy"`
	Address string                `json:"address"`
	Timeout string                `json:"timeout"`
}

type WorkspaceCommandSettings struct {
	Policy         ApprovedCommandPolicy `json:"policy"`
	Image          string                `json:"image"`
	Argv           []string              `json:"argv"`
	Timeout        string                `json:"timeout"`
	MaxInputBytes  int                   `json:"max_input_bytes"`
	MaxOutputBytes int                   `json:"max_output_bytes"`
}

type CommandPolicy struct {
	Target        gateway.CommandTarget
	Allowed       map[string]struct{}
	Definition    gateway.Definition
	input, output *jsonschema.Schema
}

func compileCommandPolicy(cfg ApprovedCommandPolicy, namespaces map[string]NamespaceSettings) (*CommandPolicy, error) {
	if gateway.ValidateID(cfg.ID) != nil || gateway.ValidateID(cfg.Revision) != nil || len(cfg.Namespaces) == 0 {
		return nil, errors.New("approved command requires an ID, revision, and allowed namespaces")
	}
	p := &CommandPolicy{
		Target:     gateway.CommandTarget{ID: cfg.ID, Revision: cfg.Revision},
		Allowed:    make(map[string]struct{}, len(cfg.Namespaces)),
		Definition: gateway.Definition{Description: cfg.Description, InputSchema: cfg.InputSchema, OutputSchema: cfg.OutputSchema},
	}
	for _, name := range cfg.Namespaces {
		_, known := namespaces[name]
		if namespaces == nil {
			known = identity.ValidNamespace(name)
		}
		_, duplicate := p.Allowed[name]
		if !known || duplicate {
			return nil, errors.New("approved command namespaces must be configured and unique")
		}
		p.Allowed[name] = struct{}{}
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

func (p *CommandPolicy) Permits(actor identity.Actor) bool {
	_, allowed := p.Allowed[actor.Namespace]
	return allowed && actor.Kind == identity.User && actor.SubjectID != ""
}

func (p *CommandPolicy) InputAllowed(raw json.RawMessage) bool {
	return workspace.ValidateApprovedCommandInput(raw, maxCommandInput) == nil && gateway.MatchesObject(p.input, raw)
}

func (p *CommandPolicy) OutputAllowed(raw json.RawMessage) bool {
	return workspace.ValidateApprovedCommandInput(raw, MaxCommandOutput) == nil && gateway.MatchesObject(p.output, raw)
}

type WorkspaceCommand struct {
	*CommandPolicy
	Process workspace.ApprovedCommandDefinition
}

func compileWorkspaceCommands(cfg []WorkspaceCommandSettings, namespaces map[string]NamespaceSettings) (map[gateway.CommandTarget]WorkspaceCommand, error) {
	commands := make(map[gateway.CommandTarget]WorkspaceCommand, len(cfg))
	for _, item := range cfg {
		policy, err := compileCommandPolicy(item.Policy, namespaces)
		if err != nil {
			return nil, err
		}
		if _, duplicate := commands[policy.Target]; duplicate {
			return nil, fmt.Errorf("duplicate isolated command %q", policy.Target.ID)
		}
		timeout, err := parseConfiguredDuration(item.Timeout, 30*time.Second)
		if err != nil {
			return nil, fmt.Errorf("command %s timeout: %w", policy.Target.ID, err)
		}
		if item.MaxInputBytes == 0 {
			item.MaxInputBytes = maxCommandInput
		}
		if item.MaxOutputBytes == 0 {
			item.MaxOutputBytes = MaxCommandOutput
		}
		if item.MaxOutputBytes > MaxCommandOutput {
			return nil, fmt.Errorf("isolated command %s output limit exceeds %d bytes", policy.Target.ID, MaxCommandOutput)
		}
		def := workspace.ApprovedCommandDefinition{Image: item.Image, Argv: item.Argv, Timeout: timeout, MaxInputBytes: item.MaxInputBytes, MaxOutputBytes: item.MaxOutputBytes}
		if err := def.Validate(); err != nil {
			return nil, fmt.Errorf("isolated command %s: %w", policy.Target.ID, err)
		}
		commands[policy.Target] = WorkspaceCommand{CommandPolicy: policy, Process: def}
	}
	return commands, nil
}

type CommandApprovalKey struct {
	Namespace string
	Binding   gateway.CommandBinding
}

type RemoteCommand struct {
	*CommandPolicy
	Address string
	Timeout time.Duration
}

type RegisteredRuntimeSettings struct {
	Namespace          string                `json:"namespace"`
	Policy             ApprovedCommandPolicy `json:"policy"`
	CapabilityID       string                `json:"capability_id"`
	CapabilityRevision string                `json:"capability_revision"`
	Artifact           toolruntime.Artifact  `json:"artifact"`
	Timeout            string                `json:"timeout"`
}

func RuntimeBinding(namespace string, b gateway.CommandBinding) toolruntime.Binding {
	return toolruntime.Binding{Namespace: namespace, CapabilityID: b.CapabilityID, CapabilityRevision: b.CapabilityRevision, CommandID: b.Target.ID, CommandRevision: b.Target.Revision}
}

type RuntimeSpec struct {
	*CommandPolicy
	Prepared *toolruntime.Registration
}

func (item RegisteredRuntimeSettings) resolve(namespaces map[string]NamespaceSettings, grants map[string]toolruntime.Grant) (RuntimeSpec, error) {
	policy, err := compileCommandPolicy(item.Policy, namespaces)
	if err != nil {
		return RuntimeSpec{}, err
	}
	if _, ok := policy.Allowed[item.Namespace]; !ok || len(policy.Allowed) != 1 ||
		gateway.ValidateID(item.CapabilityID) != nil || gateway.ValidateID(item.CapabilityRevision) != nil {
		return RuntimeSpec{}, errors.New("registered runtime requires one allowed namespace and a valid capability revision")
	}
	timeout, err := parseConfiguredDuration(item.Timeout, 30*time.Second)
	if err != nil || timeout > 5*time.Minute {
		return RuntimeSpec{}, errors.New("registered runtime timeout must be positive and at most 5m")
	}
	binding := RuntimeBinding(item.Namespace, gateway.CommandBinding{CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision, Target: policy.Target})
	prepared, err := toolruntime.PrepareRegistration(binding, item.Artifact, grants, timeout, maxCommandInput, MaxCommandOutput)
	if err != nil {
		return RuntimeSpec{}, err
	}
	return RuntimeSpec{CommandPolicy: policy, Prepared: prepared}, nil
}
