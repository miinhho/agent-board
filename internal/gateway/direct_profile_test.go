package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type directProfileStore interface {
	gateway.DirectStore
	Close() error
}

func TestDirectGatewayPublicationRejectsLegacyCommandRevisions(t *testing.T) {
	t.Run("sqlite", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "gateway.sqlite")
		testDirectGatewayPublication(t, func() (directProfileStore, error) {
			return storage.OpenSQLite(t.Context(), path)
		})
	})
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			dsn := dbtest.DSN(t, driver)
			testDirectGatewayPublication(t, func() (directProfileStore, error) {
				return storage.OpenServerStore(t.Context(), driver, dsn)
			})
		})
	}
}

func testDirectGatewayPublication(t *testing.T, open func() (directProfileStore, error)) {
	t.Helper()
	ctx := t.Context()
	store, err := open()
	must(t, err)
	t.Cleanup(func() {
		if store != nil {
			must(t, store.Close())
		}
	})
	operator := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	policy := func(_ context.Context, actor identity.Actor) bool { return actor == operator }
	legacy := gateway.NewService(store, policy)
	const schema = `{"type":"object"}`
	command := gateway.Capability{ID: "tool", Revision: "v1", Permission: "invoke", InputSchema: schema, OutputSchema: schema,
		Command: &gateway.CommandTarget{ID: "legacy", Revision: "v1"}}
	must(t, legacy.PutCapability(ctx, operator, command))
	must(t, legacy.PutUpstream(ctx, operator, gateway.Upstream{ID: "mcp", Protocol: gateway.MCP, Endpoint: "https://mcp.example"}))
	ordinary := gateway.Capability{ID: command.ID, Revision: "v2", Permission: "invoke",
		UpstreamID: "mcp", UpstreamTool: "tool", Protocol: gateway.MCP, InputSchema: schema, OutputSchema: schema}
	must(t, legacy.PutCapability(ctx, operator, ordinary))
	legacyPublication := gateway.VirtualServer{ID: "legacy", Tools: []gateway.ToolBinding{{Alias: "command", CapabilityID: command.ID, Revision: command.Revision}}}
	must(t, legacy.CreateVirtualServer(ctx, operator, legacyPublication))
	unrelated, err := legacy.GetManagedVirtualServer(ctx, operator, legacyPublication.ID)
	must(t, err)
	direct := gateway.NewDirectService(store, policy)
	if err := direct.PutCapability(ctx, operator, command); !errors.Is(err, gateway.ErrInvalid) {
		t.Fatalf("direct command registration: %v", err)
	}
	base := gateway.VirtualServer{ID: "tools", Tools: []gateway.ToolBinding{{Alias: "tool", CapabilityID: ordinary.ID, Revision: ordinary.Revision}}}
	must(t, direct.CreateVirtualServer(ctx, operator, base))
	before, err := direct.GetManagedVirtualServer(ctx, operator, base.ID)
	must(t, err)
	wantError(t, direct.CreateVirtualServer(ctx, operator, base), gateway.ErrConflict)
	both := gateway.VirtualServer{ID: base.ID, Tools: []gateway.ToolBinding{base.Tools[0], {Alias: "command", CapabilityID: command.ID, Revision: command.Revision}}}
	both.Tools[0].Alias = "replacement"
	if err := direct.PutVirtualServer(ctx, operator, both); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("direct put command alias: %v", err)
	}
	wantError(t, direct.ReplaceVirtualServer(ctx, operator, both, unrelated.ContentTag), gateway.ErrStalePublication)
	if err := direct.ReplaceVirtualServer(ctx, operator, both, before.ContentTag); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("direct replace command alias: %v", err)
	}
	both.ID = "unpublished"
	if err := direct.CreateVirtualServer(ctx, operator, both); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("direct create command alias: %v", err)
	}
	if _, err := direct.GetManagedVirtualServer(ctx, operator, both.ID); !errors.Is(err, gateway.ErrNotFound) {
		t.Fatalf("invalid creation left a server: %v", err)
	}
	must(t, store.Close())
	store, err = open()
	must(t, err)
	direct = gateway.NewDirectService(store, policy)
	after, err := direct.GetManagedVirtualServer(ctx, operator, base.ID)
	must(t, err)
	if after.ContentTag != before.ContentTag || !slices.Equal(after.Server.Tools, base.Tools) {
		t.Fatalf("refused command publication changed durable listing: %v", after)
	}
	base.Tools[0].Alias = "renamed"
	must(t, direct.ReplaceVirtualServer(ctx, operator, base, before.ContentTag))
	updated, err := direct.GetManagedVirtualServer(ctx, operator, base.ID)
	must(t, err)
	if updated.ContentTag == before.ContentTag || !slices.Equal(updated.Server.Tools, base.Tools) {
		t.Fatalf("conditional publication did not update the binding and tag: %v", updated)
	}

	approved := command
	approved.Revision = "v3"
	approved.Command = &gateway.CommandTarget{ID: "deployed", Revision: "build-6"}
	binding := gateway.CommandBinding{CapabilityID: approved.ID, CapabilityRevision: approved.Revision, Target: *approved.Command}
	direct = gateway.NewDirectServiceWithCommands(store, policy, func(namespace string, candidate gateway.CommandBinding) bool {
		return namespace == operator.Namespace && candidate == binding
	})
	wantError(t, direct.PutUpstream(ctx, operator, gateway.Upstream{ID: "insecure", Protocol: gateway.MCP, Endpoint: "http://localhost:8080"}), gateway.ErrInvalid)
	wantError(t, direct.PutCapability(ctx, operator, command), gateway.ErrInvalid)
	must(t, direct.PutCapability(ctx, operator, approved))
	deployed := gateway.ToolBinding{Alias: "deployed", CapabilityID: approved.ID, Revision: approved.Revision}
	valid := gateway.VirtualServer{ID: base.ID, Tools: []gateway.ToolBinding{base.Tools[0], deployed}}
	must(t, direct.ReplaceVirtualServer(ctx, operator, valid, updated.ContentTag))
	published, err := direct.GetManagedVirtualServer(ctx, operator, base.ID)
	must(t, err)
	rejected := gateway.VirtualServer{ID: base.ID, Tools: []gateway.ToolBinding{deployed, {Alias: "unapproved", CapabilityID: command.ID, Revision: command.Revision}}}
	wantError(t, direct.ReplaceVirtualServer(ctx, operator, rejected, published.ContentTag), gateway.ErrNotFound)
	after, err = direct.GetManagedVirtualServer(ctx, operator, base.ID)
	must(t, err)
	if after.ContentTag != published.ContentTag || !slices.Equal(after.Server.Tools, published.Server.Tools) {
		t.Fatalf("unapproved alias modified the publication: %v", after)
	}

	must(t, direct.SetGrant(ctx, operator, gateway.Grant{Kind: operator.Kind, SubjectID: operator.SubjectID, Permission: approved.Permission}, true))
	commandBackend := &directCommandBackend{}
	invoker := gateway.Invoker{Service: direct, Commands: commandBackend}
	admitted := false
	dispatchCtx := gateway.WithDispatchAdmission(ctx, func(_ context.Context, requireOperator bool) error {
		if requireOperator {
			t.Fatal("invocation required operator status")
		}
		if !admitted {
			return gateway.ErrForbidden
		}
		return nil
	})
	_, err = invoker.InvokeAlias(dispatchCtx, operator, base.ID, deployed.Alias, nil)
	wantError(t, err, gateway.ErrForbidden)
	if commandBackend.descriptions != 0 || commandBackend.invocations != 0 {
		t.Fatal("caller revoked after ingress reached the command provider")
	}
	admitted = true
	commandBackend.onDescribe = func() { admitted = false }
	_, err = invoker.InvokeCapability(dispatchCtx, operator, approved.ID, approved.Revision, nil)
	wantError(t, err, gateway.ErrForbidden)
	if commandBackend.invocations != 0 {
		t.Fatal("caller revoked during command preparation reached command execution")
	}
	admitted = true
	commandBackend.onDescribe = nil
	result, err := invoker.InvokeAlias(dispatchCtx, operator, base.ID, deployed.Alias, nil)
	must(t, err)
	if string(result.Output) != `{"ok":true}` || commandBackend.invocations != 1 {
		t.Fatalf("approved alias returned %v with %d invocations", result, commandBackend.invocations)
	}
}

type directCommandBackend struct {
	onDescribe                func()
	descriptions, invocations int
}

func (c *directCommandBackend) Describe(context.Context, identity.Actor, gateway.CommandBinding) (*gateway.Definition, error) {
	c.descriptions++
	if c.onDescribe != nil {
		c.onDescribe()
	}
	return &gateway.Definition{InputSchema: json.RawMessage(`{"type":"object"}`)}, nil
}

func (c *directCommandBackend) Invoke(context.Context, identity.Actor, gateway.CommandBinding, json.RawMessage) (*gateway.InvocationResult, error) {
	c.invocations++
	return &gateway.InvocationResult{Output: json.RawMessage(`{"ok":true}`)}, nil
}
