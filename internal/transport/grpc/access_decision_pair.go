package grpctransport

import (
	"context"
	"crypto/tls"
	"crypto/x509"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/executiondecisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type accessPairSource interface {
	access.ScopeSource
	AuthorityID() string
	AdmitExecutionPair(context.Context, string, string, string, string) (access.ExecutionPairAdmission, error)
}

type accessPairServer struct {
	source accessPairSource
	executiondecisionv1.UnimplementedExecutionAdmissionServer
	decisionv1.UnimplementedWorkspaceAdmissionServer
}

func (s *accessPairServer) Admit(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	return scopedAccessAdmit(ctx, s.source, req)
}

func (s *accessPairServer) AdmitPair(ctx context.Context, req *decisionv1.AdmitPairRequest) (*decisionv1.AdmitPairResponse, error) {
	pair, err := s.source.AdmitExecutionPair(ctx, accessCredential(ctx), req.GetNamespace(), req.GetOwnerId(), req.GetExpectedWorkloadId())
	if err != nil {
		return nil, accessWireError(err)
	}
	return &decisionv1.AdmitPairResponse{
		AuthorityId: pair.AuthorityID, Namespace: pair.Namespace, OwnerId: pair.OwnerID, WorkloadId: pair.WorkloadID,
	}, nil
}

func NewExecutionAdmissionServer(source accessPairSource, config *tls.Config, leaf *x509.Certificate) (*AccessReceiver, error) {
	rpc, err := newAccessDecisionRPC(source.AuthorityID(), config, leaf)
	if err != nil {
		return nil, err
	}
	executiondecisionv1.RegisterExecutionAdmissionServer(rpc, &accessPairServer{source: source})
	return &AccessReceiver{rpc: rpc}, nil
}

type workspaceAdmissionSource interface {
	accessPairSource
	access.RegisteredRuntimeSource
}

type workspaceAdmissionServer struct {
	*accessPairServer
	runtime access.RegisteredRuntimeSource
}

func NewWorkspaceAdmissionServer(source workspaceAdmissionSource, config *tls.Config, leaf *x509.Certificate) (*AccessReceiver, error) {
	rpc, err := newAccessDecisionRPC(source.AuthorityID(), config, leaf)
	if err != nil {
		return nil, err
	}
	decisionv1.RegisterWorkspaceAdmissionServer(rpc, &workspaceAdmissionServer{
		accessPairServer: &accessPairServer{source: source}, runtime: source,
	})
	return &AccessReceiver{rpc: rpc}, nil
}

func (s *workspaceAdmissionServer) AdmitRegisteredRuntime(ctx context.Context, req *decisionv1.AdmitRegisteredRuntimeRequest) (*decisionv1.AdmitRegisteredRuntimeResponse, error) {
	request := access.RegisteredRuntimeAdmission{
		AuthorityID: s.source.AuthorityID(), Namespace: req.GetNamespace(), OwnerID: req.GetOwnerId(),
		CredentialID: req.GetCredentialId(), WorkloadID: req.GetExpectedWorkloadId(),
	}
	if err := s.runtime.AdmitRegisteredRuntime(ctx, accessCredential(ctx), request); err != nil {
		return nil, accessWireError(err)
	}
	return &decisionv1.AdmitRegisteredRuntimeResponse{AuthorityId: request.AuthorityID, Admitted: true}, nil
}

type accessPairRPC interface {
	Admit(context.Context, *decisionv1.AdmitRequest, ...grpc.CallOption) (*decisionv1.AdmitResponse, error)
	AdmitPair(context.Context, *decisionv1.AdmitPairRequest, ...grpc.CallOption) (*decisionv1.AdmitPairResponse, error)
}

type AccessPairClient struct {
	accessScopeClient
	rpc accessPairRPC
}

func NewExecutionAdmissionClient(target, authority string, config *tls.Config) (*AccessPairClient, error) {
	return newAccessPairClient(target, authority, config, func(conn *grpc.ClientConn) accessPairRPC {
		return executiondecisionv1.NewExecutionAdmissionClient(conn)
	})
}

func NewWorkspaceAdmissionClient(target, authority string, config *tls.Config) (*AccessPairClient, error) {
	return newAccessPairClient(target, authority, config, func(conn *grpc.ClientConn) accessPairRPC {
		return decisionv1.NewWorkspaceAdmissionClient(conn)
	})
}

func newAccessPairClient(target, authority string, config *tls.Config, wire func(*grpc.ClientConn) accessPairRPC) (*AccessPairClient, error) {
	link, err := newAccessDecisionClient(target, authority, config)
	if err != nil {
		return nil, err
	}
	rpc := wire(link.conn)
	return &AccessPairClient{accessScopeClient: accessScopeClient{accessDecisionClient: link, admit: rpc.Admit}, rpc: rpc}, nil
}

func (c *AccessPairClient) AdmitRegisteredRuntime(ctx context.Context, bearer string, request access.RegisteredRuntimeAdmission) error {
	if request.AuthorityID != c.authority {
		return access.ErrAuthorityMismatch
	}
	rpc, ok := c.rpc.(decisionv1.WorkspaceAdmissionClient)
	if !ok {
		return errAccessUnavailable
	}
	res, err := rpc.AdmitRegisteredRuntime(c.requestContext(ctx, bearer), &decisionv1.AdmitRegisteredRuntimeRequest{
		Namespace: request.Namespace, OwnerId: request.OwnerID, CredentialId: request.CredentialID,
		ExpectedWorkloadId: request.WorkloadID,
	}, grpc.MaxCallSendMsgSize(2048), grpc.MaxCallRecvMsgSize(256))
	if err != nil {
		return DecodeAccessDecisionError(err)
	}
	if res.GetAuthorityId() != c.authority {
		return access.ErrAuthorityMismatch
	}
	if !res.GetAdmitted() {
		return access.ErrPermissionDenied
	}
	return nil
}

func (c *AccessPairClient) AdmitExecutionPair(ctx context.Context, bearer, namespace, owner, workload string) (access.ExecutionPairAdmission, error) {
	res, err := c.rpc.AdmitPair(c.requestContext(ctx, bearer), &decisionv1.AdmitPairRequest{
		Namespace: namespace, OwnerId: owner, ExpectedWorkloadId: workload,
	}, grpc.MaxCallSendMsgSize(2048), grpc.MaxCallRecvMsgSize(2048))
	if err != nil {
		return access.ExecutionPairAdmission{}, DecodeAccessDecisionError(err)
	}
	if res.GetAuthorityId() != c.authority || res.GetNamespace() != namespace ||
		res.GetOwnerId() != owner || res.GetWorkloadId() != workload {
		return access.ExecutionPairAdmission{}, errAccessUnavailable
	}
	return access.ExecutionPairAdmission{AuthorityID: c.authority, Namespace: namespace, OwnerID: owner, WorkloadID: workload}, nil
}

// DecodeAccessDecisionError converts known negative wire decisions back into
// the same typed errors returned by the local authority.
func DecodeAccessDecisionError(err error) error {
	switch status.Code(err) {
	case codes.Unauthenticated:
		return access.ErrUnauthenticated
	case codes.PermissionDenied:
		return access.ErrPermissionDenied
	case codes.InvalidArgument:
		return access.ErrInvalidArgument
	default:
		return err
	}
}
