package grpctransport_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	gatewaystore "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/toolruntime"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
)

// These owner tests begin after ingress admission. The installed command test
// exercises Access, TLS and the command receiver through the actual manifest.
func approvedRuntimeActorContext(ctx context.Context, actor identity.Actor, operator bool) context.Context {
	return gateway.WithDispatchAdmission(rpcauth.WithScopedActor(ctx, actor, operator), func(context.Context, bool) error { return nil })
}

func approvedRuntimeGateway(t *testing.T, router *gateway.CommandRouter) (*grpctransport.GatewayServer, *gatewaystore.SQLiteStore) {
	t.Helper()
	store, err := gatewaystore.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	service := gateway.NewDirectServiceWithCommands(store, rpcauth.IsOperator, router.Approves)
	return grpctransport.NewGatewayServer(service, router, mcphttp.NewAdapter(nil), nil), store
}

func activateApprovedRuntimeFixture(t *testing.T, items []config.RegisteredRuntimeSettings, grants map[string]catalog.Grant, observe func(catalog.Binding)) *gateway.CommandRouter {
	t.Helper()
	router := gateway.NewCommandRouter(len(items), true)
	for _, item := range items {
		spec, err := item.Prepare(grants)
		mustWork(t, err)
		program, err := toolruntime.Activate(t.Context(), spec.Prepared, observe)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, program.Close(context.Background())) })
		binding, route := program.Binding(), spec.RegisteredRoute
		router.BindRuntime(route.Policy, gateway.RegisteredRuntime{
			Approval: gateway.CommandApprovalKey{
				Namespace: binding.Namespace,
				Binding: gateway.CommandBinding{
					Target:             route.Policy.Target,
					CapabilityID:       binding.CapabilityID,
					CapabilityRevision: binding.CapabilityRevision,
				},
			},
			Mode: route.Pin.Mode, ArtifactSHA256: route.Pin.Digest,
			Permits: func(actor identity.Actor) bool { return program.Permits(binding, actor) },
			Invoke: func(ctx context.Context, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
				output, err := program.Invoke(ctx, binding, actor, input)
				if errors.Is(err, command.ErrRegisteredDenied) {
					return nil, gateway.ErrNotFound
				}
				return output, err
			},
		})
	}
	return router
}
