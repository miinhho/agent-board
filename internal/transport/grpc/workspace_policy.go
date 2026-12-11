package grpctransport

import (
	"context"
	"errors"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type WorkspacePolicyServer struct {
	wire.UnimplementedWorkspaceCreatePolicyServiceServer
	service *workspace.PolicyService
	subject func(context.Context) (identity.Principal, error)
}

// NewWorkspacePolicyServer requires the receiver's authenticated subject and a managed Workspace
// service with an authoritative namespace-operator gate. It does not register
// an endpoint or provide an authorization fallback.
func NewWorkspacePolicyServer(service *workspace.PolicyService, subject func(context.Context) (identity.Principal, error)) (*WorkspacePolicyServer, error) {
	if service == nil || subject == nil {
		return nil, errors.New("workspace policy RPC requires a managed service and a verified subject source")
	}
	return &WorkspacePolicyServer{service: service, subject: subject}, nil
}

func (s *WorkspacePolicyServer) GetCreatePolicy(ctx context.Context, req *wire.GetCreatePolicyRequest) (*wire.GetCreatePolicyResponse, error) {
	caller, err := s.subject(ctx)
	if err != nil {
		return nil, workspacePolicyError(err)
	}
	policy, err := s.service.GetCreatePolicy(ctx, identity.Actor{Namespace: req.GetNamespace(), Principal: caller})
	if err != nil {
		return nil, workspacePolicyError(err)
	}
	reply := &wire.GetCreatePolicyResponse{}
	if policy.Revision != 0 {
		reply.Policy = workspacePolicyProto(policy)
	}
	return reply, nil
}

func (s *WorkspacePolicyServer) SetCreatePolicy(ctx context.Context, req *wire.SetCreatePolicyRequest) (*wire.SetCreatePolicyResponse, error) {
	caller, err := s.subject(ctx)
	if err != nil {
		return nil, workspacePolicyError(err)
	}
	var revision *int64
	if req != nil {
		revision = req.ExpectedRevision
	}
	spec := req.GetSpec()
	receipt, err := s.service.SetCreatePolicy(ctx, identity.Actor{Namespace: req.GetNamespace(), Principal: caller}, workspace.SetCreatePolicyRequest{
		RequestID: req.GetRequestId(), ExpectedRevision: revision,
		Policy: workspace.Config{
			DefaultImage: spec.GetDefaultImage(), AllowedImages: spec.GetAllowedImages(),
			DefaultTTL: workspacePolicyTTL(spec.GetDefaultTtl()), MaxTTL: workspacePolicyTTL(spec.GetMaxTtl()),
		},
	})
	if err != nil {
		return nil, workspacePolicyError(err)
	}
	return &wire.SetCreatePolicyResponse{
		Namespace: receipt.Namespace, RequestId: receipt.RequestID, ExpectedRevision: receipt.ExpectedRevision,
		Policy: workspacePolicyProto(receipt.Policy),
	}, nil
}

func workspacePolicyTTL(value *durationpb.Duration) time.Duration {
	// Keep validation after the domain's operator check. Zero is invalid for
	// either policy TTL and cannot be mistaken for a default.
	if value == nil || value.CheckValid() != nil || value.GetNanos() != 0 {
		return 0
	}
	ttl := value.AsDuration()
	if ttl%time.Second != 0 || int64(ttl/time.Second) != value.GetSeconds() {
		return 0
	}
	return ttl
}

func workspacePolicyProto(policy workspace.CreatePolicy) *wire.CreatePolicy {
	return &wire.CreatePolicy{Revision: policy.Revision, Spec: &wire.CreatePolicySpec{
		DefaultImage: policy.DefaultImage, AllowedImages: policy.AllowedImages,
		DefaultTtl: durationpb.New(policy.DefaultTTL), MaxTtl: durationpb.New(policy.MaxTTL),
	}}
}

func workspacePolicyError(err error) error {
	switch {
	case errors.Is(err, workspace.ErrCreatePolicyDenied):
		return status.Error(codes.PermissionDenied, workspace.ErrCreatePolicyDenied.Error())
	case errors.Is(err, workspace.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, workspace.ErrCreatePolicyRevision):
		return status.Error(codes.Aborted, workspace.ErrCreatePolicyRevision.Error())
	case errors.Is(err, workspace.ErrCreatePolicyRequest):
		return status.Error(codes.AlreadyExists, workspace.ErrCreatePolicyRequest.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	}
	switch status.Code(err) {
	case codes.Unauthenticated:
		return status.Error(codes.Unauthenticated, "Workspace caller is not authenticated")
	case codes.PermissionDenied:
		return status.Error(codes.PermissionDenied, workspace.ErrCreatePolicyDenied.Error())
	case codes.Unavailable:
		return status.Error(codes.Unavailable, "Workspace policy authority is unavailable")
	default:
		return status.Error(codes.Internal, "Workspace policy operation failed")
	}
}
