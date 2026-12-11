package app

import (
	"context"
	"crypto/tls"

	"github.com/miinhho/agent-board/internal/execution"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
)

func newSelectedExecutionServer(tlsConfig *tls.Config, tasks *execution.Service, assignments *execution.WorkloadAssignmentService, authority string, source grpctransport.ScopeSource, opts ...grpc.ServerOption) *grpc.Server {
	unary, stream := grpctransport.LiveNamespace(func(ctx context.Context, bearer, namespace string) (context.Context, error) {
		decision, err := grpctransport.DecideScope(ctx, source, authority, bearer, namespace)
		if err != nil {
			return nil, err
		}
		return grpctransport.WithDecision(ctx, decision), nil
	})
	server := roleGRPC(tlsConfig, append(opts, grpc.WaitForHandlers(true), grpc.UnaryInterceptor(unary), grpc.StreamInterceptor(stream))...)
	grpctransport.RegisterManagedExecution(server, tasks, assignments)
	return server
}
