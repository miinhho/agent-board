package accessrpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc/decisionv1"
)

type workspaceAdmissionServer struct {
	decisionv1.UnimplementedWorkspaceAdmissionServer
	store *access.Store
}

func NewWorkspaceAdmissionServer(store *access.Store, config *tls.Config, workspaceLeaf *x509.Certificate) (*Receiver, error) {
	rpc, err := newPinnedDecisionRPC(store, config, workspaceLeaf, "")
	if err != nil {
		return nil, err
	}
	decisionv1.RegisterWorkspaceAdmissionServer(rpc, &workspaceAdmissionServer{store: store})
	return &Receiver{rpc: rpc}, nil
}

func (s *workspaceAdmissionServer) Admit(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	return scopedAdmit(ctx, s.store, req)
}

func (s *workspaceAdmissionServer) AdmitPair(ctx context.Context, req *decisionv1.AdmitPairRequest) (*decisionv1.AdmitPairResponse, error) {
	return admitExecutionPair(ctx, s.store, req)
}

type WorkspaceAdmissionClient struct {
	*admissionClient
	rpc decisionv1.WorkspaceAdmissionClient
}

func NewWorkspaceAdmissionClient(target, authority string, config *tls.Config) (*WorkspaceAdmissionClient, error) {
	link, err := newAdmissionClient(target, authority, config)
	if err != nil {
		return nil, err
	}
	rpc := decisionv1.NewWorkspaceAdmissionClient(link.conn)
	link.admit = rpc.Admit
	return &WorkspaceAdmissionClient{admissionClient: link, rpc: rpc}, nil
}

func (c *WorkspaceAdmissionClient) AdmitExecutionPair(ctx context.Context, bearer, namespace, owner, workload string) (access.ExecutionPairAdmission, error) {
	return c.admitPair(ctx, c.rpc.AdmitPair, bearer, namespace, owner, workload)
}
