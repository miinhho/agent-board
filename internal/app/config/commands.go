package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/app/config/internal/input"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/workspace"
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

func compileCommandPolicy(cfg ApprovedCommandPolicy, namespaces map[string]NamespaceSettings) (*gateway.CommandPolicy, error) {
	if gateway.ValidateID(cfg.ID) != nil || gateway.ValidateID(cfg.Revision) != nil || len(cfg.Namespaces) == 0 {
		return nil, errors.New("approved command requires an ID, revision, and allowed namespaces")
	}
	allowed := make(map[string]struct{}, len(cfg.Namespaces))
	for _, name := range cfg.Namespaces {
		_, known := namespaces[name]
		if namespaces == nil {
			known = identity.ValidNamespace(name)
		}
		_, duplicate := allowed[name]
		if !known || duplicate {
			return nil, errors.New("approved command namespaces must be configured and unique")
		}
		allowed[name] = struct{}{}
	}
	return gateway.NewCommandPolicy(gateway.CommandTarget{ID: cfg.ID, Revision: cfg.Revision}, allowed,
		gateway.Definition{Description: cfg.Description, InputSchema: cfg.InputSchema, OutputSchema: cfg.OutputSchema})
}

type WorkspaceCommand struct {
	*gateway.CommandPolicy
	Process workspace.ApprovedCommandDefinition
}

// CompileWorkspaceCommands validates configured policies and their process limits.
func CompileWorkspaceCommands(cfg []WorkspaceCommandSettings, namespaces map[string]NamespaceSettings) (map[gateway.CommandTarget]WorkspaceCommand, error) {
	commands := make(map[gateway.CommandTarget]WorkspaceCommand, len(cfg))
	for _, item := range cfg {
		policy, err := compileCommandPolicy(item.Policy, namespaces)
		if err != nil {
			return nil, err
		}
		if _, duplicate := commands[policy.Target]; duplicate {
			return nil, fmt.Errorf("duplicate isolated command %q", policy.Target.ID)
		}
		timeout, err := input.PositiveDuration(item.Timeout, 30*time.Second)
		if err != nil {
			return nil, fmt.Errorf("command %s timeout: %w", policy.Target.ID, err)
		}
		if item.MaxInputBytes == 0 {
			item.MaxInputBytes = gateway.MaxCommandInput
		}
		if item.MaxOutputBytes == 0 {
			item.MaxOutputBytes = gateway.MaxCommandOutput
		}
		if item.MaxOutputBytes > gateway.MaxCommandOutput {
			return nil, fmt.Errorf("isolated command %s output limit exceeds %d bytes", policy.Target.ID, gateway.MaxCommandOutput)
		}
		def := workspace.ApprovedCommandDefinition{Image: item.Image, Argv: item.Argv, Timeout: timeout, MaxInputBytes: item.MaxInputBytes, MaxOutputBytes: item.MaxOutputBytes}
		if err := def.Validate(); err != nil {
			return nil, fmt.Errorf("isolated command %s: %w", policy.Target.ID, err)
		}
		commands[policy.Target] = WorkspaceCommand{CommandPolicy: policy, Process: def}
	}
	return commands, nil
}

type RemoteCommand struct {
	*gateway.CommandPolicy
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

type RuntimeSpec struct {
	*gateway.CommandPolicy
	Prepared *toolruntime.Registration
}

// Prepare validates a runtime binding and prepares its artifact without activating it.
func (item RegisteredRuntimeSettings) Prepare(namespaces map[string]NamespaceSettings, grants map[string]toolruntime.Grant) (RuntimeSpec, error) {
	policy, err := compileCommandPolicy(item.Policy, namespaces)
	if err != nil {
		return RuntimeSpec{}, err
	}
	if _, ok := policy.Allowed[item.Namespace]; !ok || len(policy.Allowed) != 1 ||
		gateway.ValidateID(item.CapabilityID) != nil || gateway.ValidateID(item.CapabilityRevision) != nil {
		return RuntimeSpec{}, errors.New("registered runtime requires one allowed namespace and a valid capability revision")
	}
	timeout, err := input.PositiveDuration(item.Timeout, 30*time.Second)
	if err != nil || timeout > 5*time.Minute {
		return RuntimeSpec{}, errors.New("registered runtime timeout must be positive and at most 5m")
	}
	binding := toolruntime.Binding{
		Namespace: item.Namespace, CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision,
		CommandID: policy.Target.ID, CommandRevision: policy.Target.Revision,
	}
	prepared, err := toolruntime.PrepareRegistration(binding, item.Artifact, grants, timeout, gateway.MaxCommandInput, gateway.MaxCommandOutput)
	if err != nil {
		return RuntimeSpec{}, err
	}
	return RuntimeSpec{CommandPolicy: policy, Prepared: prepared}, nil
}
