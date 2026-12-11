package accessrpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc/decisionv1"
	"github.com/miinhho/agent-board/internal/access/accessrpc/executiondecisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewExecutionAdmissionServer exposes scoped and pair decisions to the enrolled Execution leaf.
func NewExecutionAdmissionServer(store *access.Store, config *tls.Config, executionLeaf *x509.Certificate) (*Receiver, error) {
	rpc, err := newPinnedDecisionRPC(store, config, executionLeaf, "")
	if err != nil {
		return nil, err
	}
	executiondecisionv1.RegisterExecutionAdmissionServer(rpc, &executionAdmissionServer{store: store})
	return &Receiver{rpc: rpc}, nil
}

type executionAdmissionServer struct {
	executiondecisionv1.UnimplementedExecutionAdmissionServer
	store *access.Store
}

func (s *executionAdmissionServer) Admit(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	return scopedAdmit(ctx, s.store, req)
}

func (s *executionAdmissionServer) AdmitPair(ctx context.Context, req *decisionv1.AdmitPairRequest) (*decisionv1.AdmitPairResponse, error) {
	return admitExecutionPair(ctx, s.store, req)
}

func admitExecutionPair(ctx context.Context, store *access.Store, req *decisionv1.AdmitPairRequest) (*decisionv1.AdmitPairResponse, error) {
	pair, err := store.AdmitExecutionPair(ctx, credential(ctx), req.GetNamespace(), req.GetOwnerId(), req.GetExpectedWorkloadId())
	if err != nil {
		return nil, wireError(err)
	}
	return &decisionv1.AdmitPairResponse{
		AuthorityId: pair.AuthorityID, Namespace: pair.Namespace, OwnerId: pair.OwnerID, WorkloadId: pair.WorkloadID,
	}, nil
}

type pairDecision func(context.Context, *decisionv1.AdmitPairRequest, ...grpc.CallOption) (*decisionv1.AdmitPairResponse, error)

func (c *admissionClient) admitPair(ctx context.Context, call pairDecision, bearer, namespace, owner, workload string) (access.ExecutionPairAdmission, error) {
	res, err := call(c.requestContext(ctx, bearer), &decisionv1.AdmitPairRequest{
		Namespace: namespace, OwnerId: owner, ExpectedWorkloadId: workload,
	}, grpc.MaxCallSendMsgSize(2048), grpc.MaxCallRecvMsgSize(2048))
	if err != nil {
		return access.ExecutionPairAdmission{}, err
	}
	if res.GetAuthorityId() != c.authority || res.GetNamespace() != namespace ||
		res.GetOwnerId() != owner || res.GetWorkloadId() != workload {
		return access.ExecutionPairAdmission{}, status.Error(codes.Unavailable, "Access pair decision did not match")
	}
	return access.ExecutionPairAdmission{AuthorityID: c.authority, Namespace: namespace, OwnerID: owner, WorkloadID: workload}, nil
}

type ExecutionAdmissionClient struct {
	*admissionClient
	rpc executiondecisionv1.ExecutionAdmissionClient
}

func NewExecutionAdmissionClient(target, authority string, config *tls.Config) (*ExecutionAdmissionClient, error) {
	link, err := newAdmissionClient(target, authority, config)
	if err != nil {
		return nil, err
	}
	rpc := executiondecisionv1.NewExecutionAdmissionClient(link.conn)
	link.admit = rpc.Admit
	return &ExecutionAdmissionClient{admissionClient: link, rpc: rpc}, nil
}

func (c *ExecutionAdmissionClient) AdmitExecutionPair(ctx context.Context, bearer, namespace, owner, workload string) (access.ExecutionPairAdmission, error) {
	return c.admitPair(ctx, c.rpc.AdmitPair, bearer, namespace, owner, workload)
}
