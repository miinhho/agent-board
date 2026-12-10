package agentboard

import (
	"context"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type WorkspaceCreatePolicySpec struct {
	DefaultImage       string
	AllowedImages      []string
	DefaultTTL, MaxTTL time.Duration
}

type WorkspaceCreatePolicy struct {
	Revision int64
	Spec     WorkspaceCreatePolicySpec
}

type WorkspaceCreatePolicyReceipt struct {
	Namespace, RequestID string
	ExpectedRevision     int64
	Policy               WorkspaceCreatePolicy
}

// GetCreatePolicy reads the configured namespace's policy. A nil policy means
// the namespace has not set one yet.
func (w *Workspaces) GetCreatePolicy(ctx context.Context) (*WorkspaceCreatePolicy, error) {
	res, err := unary(ctx, w.role, wire.NewWorkspaceCreatePolicyServiceClient, wire.WorkspaceCreatePolicyServiceClient.GetCreatePolicy,
		&wire.GetCreatePolicyRequest{Namespace: w.role.namespace})
	if err != nil || res.GetPolicy() == nil {
		return nil, err
	}
	value, err := createPolicyValue(res.GetPolicy())
	if err != nil {
		return nil, err
	}
	return &value, nil
}

// SetCreatePolicy uses revision zero to initialize a policy. Retry a lost call
// with the same request ID, expected revision, and spec to recover its receipt.
func (w *Workspaces) SetCreatePolicy(ctx context.Context, requestID string, expectedRevision int64, spec WorkspaceCreatePolicySpec) (*WorkspaceCreatePolicyReceipt, error) {
	res, err := unary(ctx, w.role, wire.NewWorkspaceCreatePolicyServiceClient, wire.WorkspaceCreatePolicyServiceClient.SetCreatePolicy,
		&wire.SetCreatePolicyRequest{Namespace: w.role.namespace, RequestId: requestID, ExpectedRevision: &expectedRevision, Spec: &wire.CreatePolicySpec{
			DefaultImage: spec.DefaultImage, AllowedImages: spec.AllowedImages,
			DefaultTtl: durationpb.New(spec.DefaultTTL), MaxTtl: durationpb.New(spec.MaxTTL),
		}})
	if err != nil {
		return nil, err
	}
	policy, err := createPolicyValue(res.GetPolicy())
	if err != nil {
		return nil, err
	}
	return &WorkspaceCreatePolicyReceipt{Namespace: res.GetNamespace(), RequestID: res.GetRequestId(), ExpectedRevision: res.GetExpectedRevision(), Policy: policy}, nil
}

func createPolicyValue(policy *wire.CreatePolicy) (WorkspaceCreatePolicy, error) {
	spec := policy.GetSpec()
	if policy.GetRevision() <= 0 || spec.GetDefaultTtl() == nil || spec.GetMaxTtl() == nil {
		return WorkspaceCreatePolicy{}, status.Error(codes.DataLoss, "missing Workspace creation policy data")
	}
	return WorkspaceCreatePolicy{Revision: policy.GetRevision(), Spec: WorkspaceCreatePolicySpec{
		DefaultImage: spec.GetDefaultImage(), AllowedImages: spec.GetAllowedImages(),
		DefaultTTL: spec.GetDefaultTtl().AsDuration(), MaxTTL: spec.GetMaxTtl().AsDuration(),
	}}, nil
}
