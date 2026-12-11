package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestCommandRouterFencesManagedDispatchAfterInputValidation(t *testing.T) {
	actor := identity.Actor{Namespace: "tenant", Principal: identity.Principal{Kind: identity.User, SubjectID: "caller"}}
	binding := CommandBinding{CapabilityID: "tool", CapabilityRevision: "r1", Target: CommandTarget{ID: "fixed", Revision: "v1"}}
	schema := json.RawMessage(`{"type":"object"}`)
	policy, err := NewCommandPolicy(binding.Target, map[string]struct{}{actor.Namespace: {}}, Definition{InputSchema: schema, OutputSchema: schema})
	if err != nil {
		t.Fatal(err)
	}
	var dispatches int
	router := NewCommandRouter(1, true)
	router.routes[binding.Target] = &commandRoute{
		CommandPolicy: policy,
		dispatch: func(context.Context, identity.Actor, json.RawMessage) (json.RawMessage, error) {
			dispatches++
			return json.RawMessage(`{"result":42}`), nil
		},
	}
	if result, err := router.Invoke(t.Context(), actor, binding, json.RawMessage(`{}`)); result != nil || !errors.Is(err, ErrForbidden) || dispatches != 0 {
		t.Fatalf("unverified invocation dispatched: %v, %v (%d calls)", result, err, dispatches)
	}
	var admissionChecks int
	ctx := WithDispatchAdmission(t.Context(), func(_ context.Context, requireOperator bool) error {
		admissionChecks++
		if requireOperator {
			t.Error("tool invocation incorrectly requires an operator")
		}
		return ErrForbidden
	})
	if result, err := router.Invoke(ctx, actor, binding, json.RawMessage(`[]`)); result != nil || !errors.Is(err, ErrInvalid) || admissionChecks != 0 || dispatches != 0 {
		t.Fatalf("bad input reached admission or dispatch: %v, %v (%d admissions, %d dispatches)", result, err, admissionChecks, dispatches)
	}
	if result, err := router.Invoke(ctx, actor, binding, json.RawMessage(`{}`)); result != nil || !errors.Is(err, ErrForbidden) || admissionChecks != 1 || dispatches != 0 {
		t.Fatalf("revoked invocation dispatched: %v, %v (%d admissions, %d dispatches)", result, err, admissionChecks, dispatches)
	}
	ctx = WithDispatchAdmission(t.Context(), func(context.Context, bool) error { return nil })
	result, err := router.Invoke(ctx, actor, binding, json.RawMessage(`{}`))
	if err != nil || result == nil || result.Failed || string(result.Output) != `{"result":42}` || dispatches != 1 {
		t.Fatalf("admitted command did not return its backend result: %v, %v (%d calls)", result, err, dispatches)
	}
}
