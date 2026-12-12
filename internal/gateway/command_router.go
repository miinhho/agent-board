package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// These outcomes let backends report a tool failure without exposing their
// private error messages or transport codes to Gateway callers.
var (
	ErrCommandExit     = errors.New("approved command exited with an error")
	ErrCommandOverflow = errors.New("approved command exceeded its output limit")
	ErrCommandOutput   = errors.New("approved command returned invalid output")
)

// CommandApprovalKey is an operator's approval of one exact deployment binding.
type CommandApprovalKey struct {
	Namespace string
	Binding   CommandBinding
}

// CommandWorkloads selects the workload configured for the caller's namespace.
type CommandWorkloads struct {
	Namespaces identity.Namespaces
	Lookup     func(namespace string) (subjectID, token string)
}

func (w CommandWorkloads) permits(actor identity.Actor) bool {
	subject, _ := w.Lookup(actor.Namespace)
	_, err := w.Namespaces.AdmitWorkload(actor, subject)
	return err == nil
}

type remoteCommandClient interface {
	Invoke(context.Context, identity.Actor, string, string, CommandTarget, json.RawMessage, time.Duration, int) (json.RawMessage, error)
}

type commandRoute struct {
	*CommandPolicy
	deployment CommandDeployment
	match      func(namespace string, binding CommandBinding) bool
	admit      func(identity.Actor) bool
	dispatch   func(context.Context, identity.Actor, json.RawMessage) (json.RawMessage, error)
}

type CommandRouter struct {
	routes              map[CommandTarget]*commandRoute
	requireLiveDispatch bool
}

// NewCommandRouter allocates the deployment route table. Bind routes before serving.
func NewCommandRouter(capacity int, requireLiveDispatch bool) *CommandRouter {
	return &CommandRouter{routes: make(map[CommandTarget]*commandRoute, capacity), requireLiveDispatch: requireLiveDispatch}
}

type RegisteredRuntime struct {
	Approval             CommandApprovalKey
	Mode, ArtifactSHA256 string
	Permits              func(identity.Actor) bool
	Invoke               func(context.Context, identity.Actor, json.RawMessage) (json.RawMessage, error)
}

func (r *CommandRouter) BindRuntime(policy *CommandPolicy, runtime RegisteredRuntime) {
	r.routes[runtime.Approval.Binding.Target] = &commandRoute{
		CommandPolicy: policy,
		deployment:    CommandDeployment{Kind: WASMCommandDeployment, Runtime: runtime.Mode, ArtifactSHA256: runtime.ArtifactSHA256},
		match: func(namespace string, binding CommandBinding) bool {
			return (CommandApprovalKey{Namespace: namespace, Binding: binding}) == runtime.Approval
		},
		admit:    runtime.Permits,
		dispatch: runtime.Invoke,
	}
}

type ApprovedWorkspaceCommands interface {
	ImageDigest(id, revision string) (string, bool)
	Invoke(context.Context, identity.Actor, string, string, json.RawMessage) (json.RawMessage, error)
}

func (r *CommandRouter) BindApprovedWorkspace(commands ApprovedWorkspaceCommands, approvals map[CommandApprovalKey]struct{}, policyFor func(CommandTarget) *CommandPolicy) {
	match := func(namespace string, binding CommandBinding) bool {
		_, ok := approvals[CommandApprovalKey{Namespace: namespace, Binding: binding}]
		return ok
	}
	for approval := range approvals {
		target := approval.Binding.Target
		if _, exists := r.routes[target]; exists {
			continue
		}
		if policy := policyFor(target); policy != nil {
			r.bindWorkspace(policy, commands, match)
		}
	}
}

func (r *CommandRouter) bindWorkspace(policy *CommandPolicy, commands ApprovedWorkspaceCommands, match func(string, CommandBinding) bool) {
	target := policy.Target
	digest, ok := commands.ImageDigest(target.ID, target.Revision)
	if !ok {
		return
	}
	r.routes[target] = &commandRoute{
		CommandPolicy: policy,
		deployment:    CommandDeployment{Kind: LocalWorkspaceCommandDeployment, WorkspaceImageDigest: digest},
		match:         match,
		dispatch: func(ctx context.Context, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
			return commands.Invoke(ctx, actor, target.ID, target.Revision, input)
		},
	}
}

func (r *CommandRouter) BindRemoteWorkspace(policy *CommandPolicy, workloads CommandWorkloads, client remoteCommandClient, timeout time.Duration) {
	target := policy.Target
	r.routes[target] = &commandRoute{
		CommandPolicy: policy,
		deployment:    CommandDeployment{Kind: RemoteWorkspaceCommandRoute},
		admit:         workloads.permits,
		dispatch: func(ctx context.Context, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
			subject, token := workloads.Lookup(actor.Namespace)
			return client.Invoke(ctx, actor, subject, token, target, input, timeout, MaxCommandOutput)
		},
	}
}

func (r *CommandRouter) match(namespace string, binding CommandBinding) (*commandRoute, bool) {
	route, ok := r.routes[binding.Target]
	if !ok {
		return nil, false
	}
	_, allowed := route.Allowed[namespace]
	return route, allowed && (route.match == nil || route.match(namespace, binding))
}

func (r *CommandRouter) selectRoute(actor identity.Actor, binding CommandBinding) (*commandRoute, bool) {
	if actor.Kind != identity.User || actor.SubjectID == "" {
		return nil, false
	}
	route, ok := r.match(actor.Namespace, binding)
	return route, ok && (route.admit == nil || route.admit(actor))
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
	return route.deployment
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
	result, err := route.dispatch(ctx, actor, input)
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
	case errors.Is(err, ErrInvalid), errors.Is(err, command.ErrInvalidCommandInput):
		return nil, ErrInvalid
	case errors.Is(err, context.Canceled):
		return nil, context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		message = "approved command exceeded its deadline"
	case errors.Is(err, command.ErrRegisteredOverload):
		message = "approved command capacity exhausted"
	case errors.Is(err, ErrCommandExit), errors.Is(err, command.ErrCommandNonzeroExit):
		message = ErrCommandExit.Error()
	case errors.Is(err, ErrCommandOverflow), errors.Is(err, command.ErrCommandOutputOverflow):
		message = ErrCommandOverflow.Error()
	case errors.Is(err, ErrCommandOutput), errors.Is(err, command.ErrInvalidCommandOutput):
		message = ErrCommandOutput.Error()
	default:
		message = "approved command unavailable"
	}
	output, err := json.Marshal(message)
	return &InvocationResult{Output: output, Failed: true}, err
}
