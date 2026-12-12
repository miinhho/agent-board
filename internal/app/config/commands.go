package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/app/config/internal/input"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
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

type WorkspaceCommandSettings struct {
	Policy         ApprovedCommandPolicy `json:"policy"`
	Image          string                `json:"image"`
	Argv           []string              `json:"argv"`
	Timeout        string                `json:"timeout"`
	MaxInputBytes  int                   `json:"max_input_bytes"`
	MaxOutputBytes int                   `json:"max_output_bytes"`
}

func compileCommandPolicy(cfg ApprovedCommandPolicy) (*gateway.CommandPolicy, error) {
	if gateway.ValidateID(cfg.ID) != nil || gateway.ValidateID(cfg.Revision) != nil || len(cfg.Namespaces) == 0 {
		return nil, errors.New("approved command requires an ID, revision, and allowed namespaces")
	}
	allowed := make(map[string]struct{}, len(cfg.Namespaces))
	for _, name := range cfg.Namespaces {
		known := identity.ValidNamespace(name)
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
func CompileWorkspaceCommands(cfg []WorkspaceCommandSettings) (map[gateway.CommandTarget]WorkspaceCommand, error) {
	commands := make(map[gateway.CommandTarget]WorkspaceCommand, len(cfg))
	for _, item := range cfg {
		policy, err := compileCommandPolicy(item.Policy)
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

type RegisteredRuntimeSettings struct {
	Namespace          string                `json:"namespace"`
	Policy             ApprovedCommandPolicy `json:"policy"`
	CapabilityID       string                `json:"capability_id"`
	CapabilityRevision string                `json:"capability_revision"`
	Artifact           catalog.Artifact      `json:"artifact"`
	Timeout            string                `json:"timeout"`
}

type RegisteredRouteSettings struct {
	Namespace          string                `json:"namespace"`
	Policy             ApprovedCommandPolicy `json:"policy"`
	CapabilityID       string                `json:"capability_id"`
	CapabilityRevision string                `json:"capability_revision"`
	Mode               string                `json:"mode"`
	Digest             string                `json:"digest"`
	Subjects           []string              `json:"subjects,omitzero"`
}

type RegisteredRoute struct {
	Policy   *gateway.CommandPolicy
	Pin      command.RegisteredPin
	subjects map[string]struct{}
}

func (item RegisteredRouteSettings) Compile() (RegisteredRoute, error) {
	pin := command.RegisteredPin{
		Namespace: item.Namespace, CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision,
		CommandID: item.Policy.ID, CommandRevision: item.Policy.Revision, Mode: item.Mode, Digest: item.Digest,
	}
	if err := pin.Validate(); err != nil {
		return RegisteredRoute{}, err
	}
	if len(item.Policy.Namespaces) != 1 || item.Policy.Namespaces[0] != item.Namespace {
		return RegisteredRoute{}, errors.New("registered command policy must allow exactly its pinned namespace")
	}
	policy, err := compileCommandPolicy(item.Policy)
	if err != nil {
		return RegisteredRoute{}, err
	}
	route := RegisteredRoute{Policy: policy, Pin: pin}
	if item.Subjects != nil {
		if len(item.Subjects) == 0 {
			return RegisteredRoute{}, errors.New("registered route subjects must be omitted or nonempty")
		}
		route.subjects = make(map[string]struct{}, len(item.Subjects))
		for _, user := range item.Subjects {
			actor := identity.Actor{Namespace: pin.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: user}}
			_, duplicate := route.subjects[user]
			if duplicate || gateway.ValidatePrincipal(actor) != nil {
				return RegisteredRoute{}, errors.New("registered route subjects must be valid and unique")
			}
			route.subjects[user] = struct{}{}
		}
	}
	return route, nil
}

func (r RegisteredRoute) Permits(actor identity.Actor) bool {
	if !r.Policy.Permits(actor) {
		return false
	}
	_, allowed := r.subjects[actor.SubjectID]
	return r.subjects == nil || allowed
}

type RuntimeSpec struct {
	RegisteredRoute RegisteredRoute
	Prepared        *catalog.Registration
}

// Prepare validates a runtime binding and prepares its artifact without activating it.
func (item RegisteredRuntimeSettings) Prepare(grants map[string]catalog.Grant) (RuntimeSpec, error) {
	route, err := (RegisteredRouteSettings{
		Namespace: item.Namespace, Policy: item.Policy, CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision,
		Mode: item.Artifact.Runtime, Digest: item.Artifact.SHA256,
	}).Compile()
	if err != nil {
		return RuntimeSpec{}, err
	}
	timeout, err := input.PositiveDuration(item.Timeout, 30*time.Second)
	if err != nil || timeout > 5*time.Minute {
		return RuntimeSpec{}, errors.New("registered runtime timeout must be positive and at most 5m")
	}
	binding := catalog.Binding{
		Namespace: item.Namespace, CapabilityID: item.CapabilityID, CapabilityRevision: item.CapabilityRevision,
		CommandID: route.Pin.CommandID, CommandRevision: route.Pin.CommandRevision,
	}
	prepared, err := catalog.PrepareRegistration(binding, item.Artifact, grants, timeout, gateway.MaxCommandInput, gateway.MaxCommandOutput)
	if err != nil {
		return RuntimeSpec{}, err
	}
	if item.Artifact.Credential != "" {
		subjects := grants[item.Artifact.Credential].Subjects
		route.subjects = make(map[string]struct{}, len(subjects))
		for _, subject := range subjects {
			route.subjects[subject.User] = struct{}{}
		}
	}
	return RuntimeSpec{RegisteredRoute: route, Prepared: prepared}, nil
}
