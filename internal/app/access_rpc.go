package app

import (
	"context"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type accessRPC struct {
	accessv1.UnimplementedAccessServiceServer
	policy    identity.Namespaces
	admission *gatewayAdmission
}

func (r accessRPC) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	if r.admission != nil {
		return r.admission.admitCaller(ctx)
	}
	principal, ok := auth.Principal(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing verified caller")
	}
	return &accessv1.GetCallerResponse{
		SubjectId: principal.SubjectID, PrincipalKind: string(principal.Kind), Namespaces: r.policy.AdmittedNames(principal),
	}, nil
}
