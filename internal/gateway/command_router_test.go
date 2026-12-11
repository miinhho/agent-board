package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestCommandRouterFencesManagedDispatchAfterInputValidation(t *testing.T) {
	actor := identity.Actor{Namespace: "tenant", Principal: identity.Principal{Kind: identity.User, SubjectID: "caller"}}
	binding := gateway.CommandBinding{CapabilityID: "tool", CapabilityRevision: "r1", Target: gateway.CommandTarget{ID: "fixed", Revision: "v1"}}
	var validated bool
	var dispatches int
	router := gateway.NewCommandRouter(map[gateway.CommandTarget]*gateway.CommandRoute{
		binding.Target: {
			Namespaces:    map[string]struct{}{actor.Namespace: {}},
			InputAllowed:  func(json.RawMessage) bool { validated = true; return true },
			OutputAllowed: func(json.RawMessage) bool { return true },
			Dispatch: func(context.Context, identity.Actor, gateway.CommandBinding, json.RawMessage) (json.RawMessage, error) {
				dispatches++
				return json.RawMessage(`{"result":42}`), nil
			},
		},
	}, true)
	if result, err := router.Invoke(t.Context(), actor, binding, json.RawMessage(`{}`)); result != nil || !errors.Is(err, gateway.ErrForbidden) || dispatches != 0 {
		t.Fatalf("unverified invocation dispatched: %v, %v (%d calls)", result, err, dispatches)
	}
	validated = false
	ctx := gateway.WithDispatchAdmission(t.Context(), func(_ context.Context, requireOperator bool) error {
		if requireOperator {
			t.Error("tool invocation incorrectly requires an operator")
		}
		if validated {
			return gateway.ErrForbidden // The credential stopped being valid while checking the input.
		}
		return nil
	})
	if result, err := router.Invoke(ctx, actor, binding, json.RawMessage(`{}`)); result != nil || !errors.Is(err, gateway.ErrForbidden) || dispatches != 0 {
		t.Fatalf("revoked invocation dispatched: %v, %v (%d calls)", result, err, dispatches)
	}
	ctx = gateway.WithDispatchAdmission(t.Context(), func(context.Context, bool) error { return nil })
	result, err := router.Invoke(ctx, actor, binding, json.RawMessage(`{}`))
	if err != nil || result == nil || result.Failed || string(result.Output) != `{"result":42}` || dispatches != 1 {
		t.Fatalf("admitted command did not return its backend result: %v, %v (%d calls)", result, err, dispatches)
	}
}
