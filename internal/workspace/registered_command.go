package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// RegisteredRuntime is installed by trusted composition. Permits is a static,
// in-memory check. Invoke enforces the installed input/output policy and returns
// only after runtime cleanup, including on cancellation. Both may run concurrently.
type RegisteredRuntime struct {
	Permits func(identity.Actor) bool
	Invoke  func(context.Context, identity.Actor, json.RawMessage) (json.RawMessage, error)
}

// RegisteredCommands executes only an exact, installed runtime for a user.
// It does not own the runtimes; composition may close them after Close succeeds.
type RegisteredCommands struct {
	runtimes                    map[command.RegisteredPin]RegisteredRuntime
	globalLimit, namespaceLimit int
	timeout                     time.Duration

	mu          sync.Mutex
	active      map[context.Context]context.CancelFunc
	byNamespace map[string]int
	closed      bool
	drained     chan struct{}
}

func NewRegisteredCommands(runtimes map[command.RegisteredPin]RegisteredRuntime, globalLimit, namespaceLimit int, timeout time.Duration) (*RegisteredCommands, error) {
	if globalLimit <= 0 || namespaceLimit <= 0 || timeout <= 0 || timeout > 5*time.Minute {
		return nil, fmt.Errorf("%w: registered commands require positive limits and a timeout of at most five minutes", ErrInvalidArgument)
	}
	for pin, runtime := range runtimes {
		if err := pin.Validate(); err != nil {
			return nil, err
		}
		if runtime.Permits == nil || runtime.Invoke == nil {
			return nil, fmt.Errorf("%w: registered runtime requires eligibility and invocation functions", ErrInvalidArgument)
		}
	}
	return &RegisteredCommands{
		runtimes: maps.Clone(runtimes), globalLimit: globalLimit, namespaceLimit: namespaceLimit, timeout: timeout,
		active: make(map[context.Context]context.CancelFunc), byNamespace: make(map[string]int), drained: make(chan struct{}),
	}, nil
}

// Invoke accepts an authenticated user from trusted composition. Admit must
// verify that call's live authority (including the originating credential and
// workload for delegated requests); a nil admit never bypasses this check.
func (r *RegisteredCommands) Invoke(ctx context.Context, actor identity.Actor, pin command.RegisteredPin, input json.RawMessage, admit func(context.Context) error) (json.RawMessage, error) {
	if pin.Validate() != nil || authorize(actor) != nil || actor.Namespace != pin.Namespace {
		return nil, command.ErrRegisteredDenied
	}
	runtime, ok := r.runtimes[pin]
	if !ok || !runtime.Permits(actor) {
		return nil, command.ErrRegisteredDenied
	}
	if admit == nil {
		return nil, command.ErrRegisteredUnavailable
	}
	ctx, err := r.reserve(ctx, pin.Namespace)
	if err != nil {
		return nil, err
	}
	defer r.release(ctx, pin.Namespace)

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	admitErr := admit(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch {
	case errors.Is(admitErr, command.ErrRegisteredDenied):
		return nil, command.ErrRegisteredDenied
	case admitErr != nil:
		return nil, command.ErrRegisteredUnavailable
	}
	result, err := runtime.Invoke(ctx, actor, input)
	if canceled := ctx.Err(); canceled != nil {
		return nil, canceled
	}
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (r *RegisteredCommands) reserve(ctx context.Context, namespace string) (context.Context, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, command.ErrRegisteredUnavailable
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(r.active) >= r.globalLimit || r.byNamespace[namespace] >= r.namespaceLimit {
		return nil, command.ErrRegisteredOverload
	}
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	r.active[ctx] = cancel
	r.byNamespace[namespace]++
	return ctx, nil
}

func (r *RegisteredCommands) release(ctx context.Context, namespace string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.active[ctx]()
	delete(r.active, ctx)
	if r.byNamespace[namespace] == 1 {
		delete(r.byNamespace, namespace)
	} else {
		r.byNamespace[namespace]--
	}
	if r.closed && len(r.active) == 0 {
		close(r.drained)
	}
}

// Close fences new admissions, cancels active calls and waits for them to
// return. A caller whose wait expires can call Close again to finish draining.
func (r *RegisteredCommands) Close(ctx context.Context) error {
	r.mu.Lock()
	if !r.closed {
		r.closed = true
		for _, cancel := range r.active {
			cancel()
		}
		if len(r.active) == 0 {
			close(r.drained)
		}
	}
	r.mu.Unlock()

	select {
	case <-r.drained:
		return nil
	default:
	}
	select {
	case <-r.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
