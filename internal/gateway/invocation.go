package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/identity"
	jsonschema "github.com/santhosh-tekuri/jsonschema/v6"
)

// CommandBinding is derived from the grant-checked registry, not caller input.
type CommandBinding struct {
	CapabilityID, CapabilityRevision string
	Target                           CommandTarget
}

func (r ToolRoute) CommandBinding() CommandBinding {
	return CommandBinding{CapabilityID: r.CapabilityID, CapabilityRevision: r.Revision, Target: *r.Command}
}

type Definition struct {
	Description               string
	InputSchema, OutputSchema json.RawMessage
}

type InvocationResult struct {
	Output json.RawMessage
	Failed bool // An executed tool reported failure; not an authorization or transport error.
}

type CommandProvider interface {
	Describe(context.Context, identity.Actor, CommandBinding) (*Definition, error)
	Invoke(context.Context, identity.Actor, CommandBinding, json.RawMessage) (*InvocationResult, error)
}

// UpstreamInvoker must call beforeDispatch after any connection handshake
// and immediately before sending the operation to the bound backend.
type UpstreamInvoker func(ctx context.Context, route ToolRoute, input json.RawMessage, beforeDispatch func() error) (*InvocationResult, error)

// Invoker applies the same policy to direct calls and published aliases. The
// trusted entrypoint selects the backend adapters; callers cannot supply one.
type Invoker struct {
	Service  *Service
	Commands CommandProvider
	Upstream UpstreamInvoker
}

func (i Invoker) InvokeCapability(ctx context.Context, p identity.Actor, id, revision string, input json.RawMessage) (*InvocationResult, error) {
	if err := ValidatePrincipal(p); err != nil {
		return nil, err
	}
	if ValidateID(id) != nil || (revision != "" && ValidateID(revision) != nil) {
		return nil, ErrInvalid
	}
	return i.invoke(ctx, p, input, func() (ToolRoute, error) { return i.Service.store.ResolveRevision(ctx, p, id, revision) })
}

func (i Invoker) InvokeAlias(ctx context.Context, p identity.Actor, serverID, alias string, input json.RawMessage) (*InvocationResult, error) {
	return i.invoke(ctx, p, input, func() (ToolRoute, error) { return i.Service.ResolveTool(ctx, p, serverID, alias) })
}

func (i Invoker) invoke(ctx context.Context, p identity.Actor, input json.RawMessage, resolve func() (ToolRoute, error)) (*InvocationResult, error) {
	route, err := resolve()
	if err != nil {
		return nil, err
	}
	var binding CommandBinding
	if route.Command != nil {
		if i.Commands == nil {
			return nil, ErrNotFound
		}
		binding = route.CommandBinding()
		definition, err := i.Commands.Describe(ctx, p, binding)
		if err != nil {
			return nil, err
		}
		if definition == nil || len(definition.InputSchema) == 0 {
			return nil, fmt.Errorf("%w: missing command definition", ErrUpstream)
		}
	}
	if len(input) == 0 {
		input = json.RawMessage(`{}`)
	}
	trimmed := bytes.TrimSpace(input)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) || !i.Service.matches(route.InputSchema, input) {
		return nil, ErrInvalid
	}
	beforeDispatch := func() error {
		current, err := resolve()
		if err != nil {
			return err
		}
		if current.CapabilityID != route.CapabilityID || current.Revision != route.Revision ||
			current.Endpoint != route.Endpoint || current.UpstreamTool != route.UpstreamTool ||
			(current.Command == nil) != (route.Command == nil) ||
			(route.Command != nil && *current.Command != *route.Command) {
			return ErrNotFound
		}
		return nil
	}
	var result *InvocationResult
	if route.Command != nil {
		if err := beforeDispatch(); err != nil {
			return nil, err
		}
		result, err = i.Commands.Invoke(ctx, p, binding, input)
		if err != nil {
			return nil, err
		}
	} else {
		if i.Upstream == nil {
			return nil, ErrUpstream
		}
		result, err = i.Upstream(ctx, route, input, beforeDispatch)
		if err != nil {
			return nil, err
		}
	}
	if result == nil || !json.Valid(result.Output) || (!result.Failed && !i.Service.matches(route.OutputSchema, result.Output)) {
		return nil, fmt.Errorf("%w: invalid capability output", ErrUpstream)
	}
	return result, nil
}

func (s *Service) matches(text string, value json.RawMessage) bool {
	if text == "" {
		return true
	} // Unversioned registrations use the backend's native contract.
	compiled, ok := s.schemas.Load(text)
	if !ok {
		schema, err := CompileObjectSchema([]byte(text))
		if err != nil {
			return false
		}
		compiled, _ = s.schemas.LoadOrStore(text, schema)
	}
	return MatchesObject(compiled.(*jsonschema.Schema), value)
}
