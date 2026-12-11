package grpctransport

import (
	"context"
	"crypto/tls"
	"errors"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func NewManagedExecutionReceiver(tlsConfig *tls.Config, tasks *execution.Service, assignments *execution.WorkloadAssignmentService, authority string, source access.ScopeSource, opts ...grpc.ServerOption) *grpc.Server {
	unary, stream := LiveNamespace(func(ctx context.Context, bearer, namespace string) (context.Context, error) {
		decision, err := access.ReadScope(ctx, source, authority, bearer, namespace)
		if err != nil {
			return nil, err
		}
		return WithDecision(ctx, decision), nil
	})
	opts = append(opts, grpc.WaitForHandlers(true), grpc.UnaryInterceptor(unary), grpc.StreamInterceptor(stream))
	if tlsConfig != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)))
	}
	server := grpc.NewServer(opts...)
	RegisterManagedExecution(server, tasks, assignments)
	return server
}

// NewManagedWorkspaceReceiver serves only the selected Workspace public APIs.
func NewManagedWorkspaceReceiver(tlsConfig *tls.Config, service *workspace.PolicyService, authority string, source access.ScopeSource, opts ...grpc.ServerOption) (*grpc.Server, error) {
	if tlsConfig == nil || len(tlsConfig.Certificates) == 0 || service == nil || authority == "" || source == nil {
		return nil, errors.New("direct Workspace requires TLS, a managed service and a selected Access authority")
	}
	policy, err := NewWorkspacePolicyServer(service, func(ctx context.Context) (identity.Principal, error) {
		actor, err := rpcauth.Actor(ctx)
		return actor.Principal, err
	})
	if err != nil {
		return nil, err
	}
	receiver := NewDirectWorkspace(service, func(ctx context.Context, token, namespace string) (access.Admission, error) {
		return DecideScope(ctx, source, authority, token, namespace)
	})
	server := grpc.NewServer(append(opts, grpc.Creds(credentials.NewTLS(tlsConfig)), grpc.UnaryInterceptor(receiver.Admit), grpc.WaitForHandlers(true))...)
	workspacev1.RegisterWorkspaceServiceServer(server, receiver)
	workspacev1.RegisterWorkspaceCreatePolicyServiceServer(server, policy)
	return server, nil
}
