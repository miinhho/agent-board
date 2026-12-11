package mcphttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestCommandRoutesPersistAndCheckLiveEligibility(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "gateway.sqlite")
	operator := identity.Actor{Namespace: "namespace", Principal: identity.Principal{SubjectID: "operator", Kind: identity.Workload}}
	actor := identity.Actor{Namespace: operator.Namespace, Principal: identity.Principal{SubjectID: "caller", Kind: identity.User}}
	other := actor
	other.Namespace = "other"
	isOperator := func(_ context.Context, p identity.Actor) bool { return p == operator }
	target := gateway.CommandTarget{ID: "format", Revision: "v1"}
	command := gateway.Capability{ID: "format-cap", Permission: "tool.format", Command: &target}
	grant := gateway.Grant{Kind: actor.Kind, SubjectID: actor.SubjectID, Permission: command.Permission}
	virtual := gateway.VirtualServer{ID: "project", Tools: []gateway.ToolBinding{{Alias: "format.text", CapabilityID: command.ID}}}
	store, err := storage.OpenSQLite(ctx, path)
	must(t, err)
	svc := gateway.NewService(store, isOperator)
	must(t, svc.PutCapability(ctx, operator, command))
	must(t, svc.PutVirtualServer(ctx, operator, virtual))
	must(t, svc.SetGrant(ctx, operator, grant, true))
	changed := command
	changed.Command = &gateway.CommandTarget{ID: target.ID, Revision: "v2"}
	if err := svc.PutCapability(ctx, operator, changed); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("revision replacement: %v", err)
	}
	must(t, svc.PutUpstream(ctx, operator, gateway.Upstream{ID: "a2a", Protocol: gateway.A2A, Endpoint: "https://example.test"}))
	a2a := gateway.Capability{ID: "a2a-cap", UpstreamID: "a2a", Protocol: gateway.A2A, Permission: command.Permission}
	must(t, svc.PutCapability(ctx, operator, a2a))
	changed = command
	changed.ID = a2a.ID
	if err := svc.PutCapability(ctx, operator, changed); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("command overwrote upstream capability: %v", err)
	}
	a2a.ID = command.ID
	if err := svc.PutCapability(ctx, operator, a2a); !errors.Is(err, gateway.ErrConflict) {
		t.Fatalf("upstream capability overwrote command: %v", err)
	}
	if err := svc.PutVirtualServer(ctx, operator, gateway.VirtualServer{ID: virtual.ID, Tools: []gateway.ToolBinding{{Alias: "not-a-tool", CapabilityID: "a2a-cap"}}}); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("A2A binding: %v", err)
	}
	must(t, store.Close())
	store, err = storage.OpenSQLite(ctx, path)
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	svc = gateway.NewService(store, isOperator)

	capabilities, err := svc.ListCapabilities(ctx, actor)
	must(t, err)
	if len(capabilities) != 2 || capabilities[1].ID != command.ID || capabilities[1].Command == nil || *capabilities[1].Command != target || capabilities[1].Protocol != "" {
		t.Fatalf("unexpected persisted capabilities: %+v", capabilities)
	}
	servers, err := svc.ListVirtualServers(ctx, actor)
	must(t, err)
	if len(servers) != 1 || servers[0] != virtual.ID {
		t.Fatalf("command-only server not discoverable: %v", servers)
	}
	alias := virtual.Tools[0].Alias
	provider := &recordingCommand{actor: actor, target: target}
	listed, err := mcphttp.ListTools(ctx, svc, actor, virtual.ID)
	must(t, err)
	if len(listed) != 0 {
		t.Fatalf("command without provider was listed: %v", listed)
	}
	_, err = mcphttp.CallTool(ctx, svc, actor, virtual.ID, alias, nil)
	if !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("command without provider was callable: %v", err)
	}
	_, err = mcphttp.CallTool(ctx, svc, other, virtual.ID, alias, nil, provider)
	if !errors.Is(err, gateway.ErrNotFound) || provider.described.Load() != 0 || provider.invoked.Load() != 0 {
		t.Fatalf("cross-namespace command lookup: %v, described=%d invoked=%d", err, provider.described.Load(), provider.invoked.Load())
	}
	result, err := mcphttp.CallTool(ctx, svc, actor, virtual.ID, alias, json.RawMessage(`{"text":"hello"}`), provider)
	must(t, err)
	if got := result.Content[0].(*mcp.TextContent).Text; got != "hello" {
		t.Fatalf("unexpected command output: %q", got)
	}
	listed, err = mcphttp.ListTools(ctx, svc, actor, virtual.ID, provider)
	must(t, err)
	if len(listed) != 1 || listed[0].Name != alias || listed[0].Description != "format text" {
		t.Fatalf("command schema not projected under alias: %+v", listed)
	}

	provider.denied = true
	listed, err = mcphttp.ListTools(ctx, svc, actor, virtual.ID, provider)
	must(t, err)
	_, err = mcphttp.CallTool(ctx, svc, actor, virtual.ID, alias, nil, provider)
	if !errors.Is(err, gateway.ErrForbidden) || len(listed) != 0 || provider.invoked.Load() != 1 {
		t.Fatalf("ineligible command: %v, listed=%d invoked=%d", err, len(listed), provider.invoked.Load())
	}
	provider.denied = false
	provider.onDescribe = func() error { return svc.SetGrant(ctx, operator, grant, false) }
	_, err = mcphttp.CallTool(ctx, svc, actor, virtual.ID, alias, nil, provider)
	if !errors.Is(err, gateway.ErrNotFound) || provider.invoked.Load() != 1 {
		t.Fatalf("revocation during eligibility check: %v, invoked=%d", err, provider.invoked.Load())
	}
	must(t, svc.SetGrant(ctx, operator, grant, true))
	invoker := gateway.Invoker{Service: svc, Commands: provider}
	_, err = invoker.InvokeCapability(ctx, actor, command.ID, command.Revision, nil)
	if !errors.Is(err, gateway.ErrNotFound) || provider.invoked.Load() != 1 {
		t.Fatalf("direct command ignored revocation during eligibility check: %v, invoked=%d", err, provider.invoked.Load())
	}
	described := provider.described.Load()
	listed, err = mcphttp.ListTools(ctx, svc, actor, virtual.ID, provider)
	must(t, err)
	_, err = mcphttp.CallTool(ctx, svc, actor, virtual.ID, alias, nil, provider)
	if !errors.Is(err, gateway.ErrNotFound) || len(listed) != 0 || provider.described.Load() != described || provider.invoked.Load() != 1 {
		t.Fatalf("revoked command examined or invoked: %v, listed=%d described=%d invoked=%d", err, len(listed), provider.described.Load(), provider.invoked.Load())
	}
}

type recordingCommand struct {
	actor              identity.Actor
	target             gateway.CommandTarget
	inputSchema        json.RawMessage
	described, invoked atomic.Int32
	denied             bool
	onDescribe         func() error
}

func (c *recordingCommand) Describe(_ context.Context, actor identity.Actor, binding gateway.CommandBinding) (*gateway.Definition, error) {
	c.described.Add(1)
	if c.denied || actor != c.actor || binding.Target != c.target {
		return nil, gateway.ErrForbidden
	}
	if c.onDescribe != nil {
		if err := c.onDescribe(); err != nil {
			return nil, err
		}
	}
	schema := c.inputSchema
	if schema == nil {
		schema = json.RawMessage(`{"type":"object"}`)
	}
	return &gateway.Definition{Description: "format text", InputSchema: schema}, nil
}

func (c *recordingCommand) Invoke(_ context.Context, actor identity.Actor, binding gateway.CommandBinding, args json.RawMessage) (*gateway.InvocationResult, error) {
	c.invoked.Add(1)
	if actor != c.actor || binding.Target != c.target {
		return nil, gateway.ErrForbidden
	}
	var input struct{ Text string }
	if err := json.Unmarshal(args, &input); err != nil {
		return nil, err
	}
	output, err := json.Marshal(input.Text)
	return &gateway.InvocationResult{Output: output}, err
}
