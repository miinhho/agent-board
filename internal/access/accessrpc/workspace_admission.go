package accessrpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc/decisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

var errWorkspaceTrustMismatch = statusReason(codes.Unavailable, "Workspace service trust did not match", "WORKSPACE_TRUST_MISMATCH")

type workspaceAdmissionServer struct {
	decisionv1.UnimplementedWorkspaceAdmissionServer
	admissionServer
}

func NewWorkspaceAdmissionServer(store *access.Store, config *tls.Config, workspaceLeaf *x509.Certificate) (*Receiver, error) {
	leaf, err := decisionPeer(config, workspaceLeaf)
	if err != nil {
		return nil, err
	}
	base := admissionServer{store: store, leaf: leaf, trustError: errWorkspaceTrustMismatch}
	return newServer(store, config, func(server grpc.ServiceRegistrar) {
		decisionv1.RegisterWorkspaceAdmissionServer(server, &workspaceAdmissionServer{admissionServer: base})
	})
}

func (s *workspaceAdmissionServer) Admit(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	return s.admit(ctx, req)
}

type WorkspaceAdmissionClient struct{ *admissionClient }

func NewWorkspaceAdmissionClient(target, authority string, config *tls.Config) (*WorkspaceAdmissionClient, error) {
	link, err := newAdmissionClient(target, authority, config)
	if err != nil {
		return nil, err
	}
	link.admit = decisionv1.NewWorkspaceAdmissionClient(link.conn).Admit
	return &WorkspaceAdmissionClient{admissionClient: link}, nil
}
