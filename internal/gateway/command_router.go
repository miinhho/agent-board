package gateway

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// These outcomes let backends report a tool failure without exposing their
// private error messages or transport codes to Gateway callers.
var (
	ErrCommandExit     = errors.New("approved command exited with an error")
	ErrCommandOverflow = errors.New("approved command exceeded its output limit")
	ErrCommandOutput   = errors.New("approved command returned invalid output")
)

// CommandRoute is a deployment-owned backend port. Match is an optional
// binding restriction, while Admit is an optional per-caller restriction that
// does not affect which deployment an operator can inspect or publish.
type CommandRoute struct {
	Definition    Definition
	Namespaces    map[string]struct{}
	Deployment    CommandDeployment
	Match         func(namespace string, binding CommandBinding) bool
	Admit         func(actor identity.Actor, binding CommandBinding) bool
	InputAllowed  func(json.RawMessage) bool
	OutputAllowed func(json.RawMessage) bool
	Dispatch      func(context.Context, identity.Actor, CommandBinding, json.RawMessage) (json.RawMessage, error)
}

type CommandRouter struct {
	routes              map[CommandTarget]*CommandRoute
	requireLiveDispatch bool
}

// NewCommandRouter takes ownership of the deployment's immutable routes.
func NewCommandRouter(routes map[CommandTarget]*CommandRoute, requireLiveDispatch bool) *CommandRouter {
	return &CommandRouter{routes: routes, requireLiveDispatch: requireLiveDispatch}
}

func (r *CommandRouter) match(namespace string, binding CommandBinding) (*CommandRoute, bool) {
	route, ok := r.routes[binding.Target]
	if !ok {
		return nil, false
	}
	_, allowed := route.Namespaces[namespace]
	return route, allowed && (route.Match == nil || route.Match(namespace, binding))
}

func (r *CommandRouter) selectRoute(actor identity.Actor, binding CommandBinding) (*CommandRoute, bool) {
	if actor.Kind != identity.User || actor.SubjectID == "" {
		return nil, false
	}
	route, ok := r.match(actor.Namespace, binding)
	return route, ok && (route.Admit == nil || route.Admit(actor, binding))
}

// Approves checks publication eligibility without executing a backend or
// depending on its caller-specific authorization policy.
func (r *CommandRouter) Approves(namespace string, binding CommandBinding) bool {
	_, ok := r.match(namespace, binding)
	return ok
}

func (r *CommandRouter) Permits(actor identity.Actor, binding CommandBinding) bool {
	_, ok := r.selectRoute(actor, binding)
	return ok
}

func (r *CommandRouter) Deployment(namespace string, binding CommandBinding) CommandDeployment {
	route, ok := r.match(namespace, binding)
	if !ok {
		return CommandDeployment{}
	}
	return route.Deployment
}

func (r *CommandRouter) Describe(_ context.Context, actor identity.Actor, binding CommandBinding) (*Definition, error) {
	route, ok := r.selectRoute(actor, binding)
	if !ok {
		return nil, ErrNotFound
	}
	return &route.Definition, nil
}

func (r *CommandRouter) Invoke(ctx context.Context, actor identity.Actor, binding CommandBinding, input json.RawMessage) (*InvocationResult, error) {
	route, ok := r.selectRoute(actor, binding)
	if !ok {
		return nil, ErrNotFound
	}
	if !route.InputAllowed(input) {
		return nil, ErrInvalid
	}
	if r.requireLiveDispatch {
		admit := DispatchAdmissionFrom(ctx)
		if admit == nil {
			return nil, ErrForbidden
		}
		if err := admit(ctx, false); err != nil {
			return nil, err
		}
	}
	result, err := route.Dispatch(ctx, actor, binding, input)
	if err != nil {
		return commandToolFailure(err)
	}
	if !route.OutputAllowed(result) {
		return commandToolFailure(ErrCommandOutput)
	}
	return &InvocationResult{Output: result}, nil
}

func commandToolFailure(err error) (*InvocationResult, error) {
	var message string
	switch {
	case errors.Is(err, ErrNotFound):
		return nil, ErrNotFound
	case errors.Is(err, ErrInvalid):
		return nil, ErrInvalid
	case errors.Is(err, context.Canceled):
		return nil, context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		message = "approved command exceeded its deadline"
	case errors.Is(err, ErrCommandExit):
		message = ErrCommandExit.Error()
	case errors.Is(err, ErrCommandOverflow):
		message = ErrCommandOverflow.Error()
	case errors.Is(err, ErrCommandOutput):
		message = ErrCommandOutput.Error()
	default:
		message = "approved command unavailable"
	}
	output, err := json.Marshal(message)
	return &InvocationResult{Output: output, Failed: true}, err
}
