package grpctransport_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/app"
	"github.com/miinhho/agent-board/internal/app/config"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	gatewaystore "github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/toolruntime"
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

func activateApprovedRuntimeFixture(t *testing.T, items []config.RegisteredRuntimeSettings, grants map[string]toolruntime.Grant, observe func(toolruntime.Binding)) *gateway.CommandRouter {
	t.Helper()
	router := gateway.NewCommandRouter(len(items), true)
	for _, item := range items {
		spec, err := item.Prepare(grants)
		mustWork(t, err)
		program, err := spec.Prepared.Activate(t.Context())
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, program.Close(context.Background())) })
		if observe != nil {
			program.SetInvocationObserver(observe)
		}
		app.BindRegisteredRuntime(router, spec.CommandPolicy, program)
	}
	return router
}
