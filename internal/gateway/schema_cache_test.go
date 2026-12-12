package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type schemaRevisionStore struct {
	Store
	revisions map[string]ToolRoute
}

func (s schemaRevisionStore) ResolveRevision(_ context.Context, _ identity.Actor, _, revision string) (ToolRoute, error) {
	return s.revisions[revision], nil
}

func revisionSchema(field string, value int) string {
	return fmt.Sprintf(`{"type":"object","required":[%q],"properties":{%q:{"const":%d}}}`, field, field, value)
}

func TestSchemaCacheRetainsHotRevisionsAndRevalidatesEvictedOnes(t *testing.T) {
	const count = schemaCacheLimit + 1
	var ids [count]string
	revisions := make(map[string]ToolRoute, count)
	for n := range count {
		id := fmt.Sprintf("r%d", n)
		ids[n] = id
		revisions[id] = ToolRoute{CapabilityID: "example", Revision: id,
			InputSchema: revisionSchema("n", n), OutputSchema: revisionSchema("out", n)}
	}
	service := NewService(schemaRevisionStore{revisions: revisions}, nil)
	upstream := func(_ context.Context, route ToolRoute, _ json.RawMessage, admit func() error) (*InvocationResult, error) {
		if err := admit(); err != nil {
			return nil, err
		}
		return &InvocationResult{Output: json.RawMessage(`{"out":` + route.Revision[1:] + `}`)}, nil
	}
	invoker := Invoker{Service: service, Upstream: upstream}
	actor := identity.Actor{Namespace: "tenant", Principal: identity.Principal{Kind: identity.User, SubjectID: "user"}}
	invoke := func(n int) {
		input := json.RawMessage(fmt.Sprintf(`{"n":%d}`, n))
		got, err := invoker.InvokeCapability(t.Context(), actor, "example", ids[n], input)
		if err != nil || got == nil || string(got.Output) != `{"out":`+ids[n][1:]+`}` {
			t.Errorf("revision %s: got %+v, %v", ids[n], got, err)
		}
	}
	for n := 1; n < count; n++ {
		invoke(n)
		invoke(0)
	}
	hot, old := revisions[ids[0]], revisions[ids[1]]
	if retained := len(service.schemas.entries); retained != schemaCacheLimit {
		t.Fatalf("retained %d validators, want a full bounded cache of %d", retained, schemaCacheLimit)
	}
	if service.schemas.entries[hot.InputSchema] == nil ||
		service.schemas.entries[old.InputSchema] != nil || service.schemas.entries[old.OutputSchema] != nil {
		t.Fatal("eviction did not retain the hot revision and evict the inactive one")
	}
	dispatched := false
	wrong := Invoker{Service: service, Upstream: func(_ context.Context, _ ToolRoute, _ json.RawMessage, admit func() error) (*InvocationResult, error) {
		dispatched = true
		if err := admit(); err != nil {
			return nil, err
		}
		return &InvocationResult{Output: json.RawMessage(`{"out":0}`)}, nil
	}}
	if _, err := wrong.InvokeCapability(t.Context(), actor, "example", ids[1], json.RawMessage(`{"n":0}`)); !errors.Is(err, ErrInvalid) || dispatched {
		t.Fatalf("evicted revision dispatched invalid input: %v", err)
	}
	if _, err := wrong.InvokeCapability(t.Context(), actor, "example", ids[1], json.RawMessage(`{"n":1}`)); !errors.Is(err, ErrUpstream) || !dispatched {
		t.Fatalf("historical revision accepted a different output schema: %v", err)
	}
	invoke(1)

	var concurrent sync.WaitGroup
	for n := range count {
		concurrent.Go(func() { invoke(n) })
	}
	concurrent.Wait()
	if retained := len(service.schemas.entries); retained > schemaCacheLimit {
		t.Fatalf("concurrent requests grew the cache to %d validators", retained)
	}
}

func BenchmarkSchemaValidationCache(b *testing.B) {
	schema, input := revisionSchema("n", 7), json.RawMessage(`{"n":7}`)
	b.Run("cold", func(b *testing.B) {
		for b.Loop() {
			var service Service
			if !service.matches(schema, input) {
				b.Fatal("valid input rejected")
			}
		}
	})
	b.Run("warm", func(b *testing.B) {
		var service Service
		if !service.matches(schema, input) {
			b.Fatal("valid input rejected")
		}
		for b.Loop() {
			if !service.matches(schema, input) {
				b.Fatal("valid input rejected")
			}
		}
	})
}
