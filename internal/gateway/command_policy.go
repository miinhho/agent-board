package gateway

import (
	"encoding/json"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	MaxCommandInput  = 64 << 10
	MaxCommandOutput = 256 << 10 // Text and structured MCP results both JSON-escape this output.
)

// CommandPolicy is the deployment-owned description, namespace scope and schemas
// for one approved command target.
type CommandPolicy struct {
	Target        CommandTarget
	Allowed       map[string]struct{}
	Definition    Definition
	input, output *jsonschema.Schema
}

func NewCommandPolicy(target CommandTarget, allowed map[string]struct{}, definition Definition) (*CommandPolicy, error) {
	input, err := CompileObjectSchema(definition.InputSchema)
	if err != nil {
		return nil, errors.New("invalid approved command input schema")
	}
	output, err := CompileObjectSchema(definition.OutputSchema)
	if err != nil {
		return nil, errors.New("invalid approved command output schema")
	}
	return &CommandPolicy{Target: target, Allowed: allowed, Definition: definition, input: input, output: output}, nil
}

func (p *CommandPolicy) Permits(actor identity.Actor) bool {
	_, allowed := p.Allowed[actor.Namespace]
	return allowed && actor.Kind == identity.User && actor.SubjectID != ""
}

func (p *CommandPolicy) InputAllowed(raw json.RawMessage) bool {
	return workspace.ValidateApprovedCommandInput(raw, MaxCommandInput) == nil && MatchesObject(p.input, raw)
}

func (p *CommandPolicy) OutputAllowed(raw json.RawMessage) bool {
	return workspace.ValidateApprovedCommandInput(raw, MaxCommandOutput) == nil && MatchesObject(p.output, raw)
}
