package app

import (
	"context"
	"crypto/tls"
	"errors"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
)

// The selected receiver shares the managed service but not the legacy auth
// chain. The launcher owns its listener, Access link, service and store.
func newDirectWorkspaceReceiver(tlsConfig *tls.Config, service *workspace.PolicyService, authority string, source grpctransport.ScopeSource, opts ...grpc.ServerOption) (*grpc.Server, error) {
	if tlsConfig == nil || len(tlsConfig.Certificates) == 0 || service == nil || authority == "" || source == nil {
		return nil, errors.New("direct Workspace requires TLS, a managed service and a selected Access authority")
	}
	policy, err := grpctransport.NewWorkspacePolicyServer(service, func(ctx context.Context) (identity.Principal, error) {
		actor, err := rpcauth.Actor(ctx)
		return actor.Principal, err
	})
	if err != nil {
		return nil, err
	}
	receiver := grpctransport.NewDirectWorkspace(service, func(ctx context.Context, token, namespace string) (access.Admission, error) {
		return grpctransport.DecideScope(ctx, source, authority, token, namespace)
	})
	server := roleGRPC(tlsConfig, append(opts, grpc.UnaryInterceptor(receiver.Admit), grpc.WaitForHandlers(true))...)
	workspacev1.RegisterWorkspaceServiceServer(server, receiver)
	workspacev1.RegisterWorkspaceCreatePolicyServiceServer(server, policy)
	return server, nil
}
