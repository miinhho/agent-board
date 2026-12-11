package accessrpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc/executiondecisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// NewExecutionAdmissionServer serves only the private pair decision for one enrolled Execution leaf.
func NewExecutionAdmissionServer(store *access.Store, config *tls.Config, executionLeaf *x509.Certificate) (*Receiver, error) {
	if store == nil || config == nil || config.ClientCAs == nil || len(config.Certificates) != 1 ||
		len(config.Certificates[0].Certificate) == 0 || config.GetConfigForClient != nil || config.GetCertificate != nil ||
		config.VerifyConnection != nil || config.VerifyPeerCertificate != nil || executionLeaf == nil {
		return nil, errors.New("fixed Access TLS, client trust and an enrolled Execution certificate are required")
	}
	listener, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil {
		return nil, errors.New("invalid Access listener certificate")
	}
	leaf, err := x509.ParseCertificate(executionLeaf.Raw)
	if err != nil || bytes.Equal(leaf.RawSubjectPublicKeyInfo, listener.RawSubjectPublicKeyInfo) {
		return nil, errors.New("a distinct Execution client certificate is required")
	}
	config = config.Clone()
	config.ClientAuth = tls.RequireAndVerifyClientCert
	config.SessionTicketsDisabled = true
	pin := sha256.Sum256(leaf.Raw)
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || sha256.Sum256(state.VerifiedChains[0][0].Raw) != pin {
			return errors.New("unenrolled Execution service certificate")
		}
		return nil
	}
	rpc := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)), grpc.MaxRecvMsgSize(2048),
		grpc.UnaryInterceptor(requireAuthority(store.AuthorityID())))
	executiondecisionv1.RegisterExecutionAdmissionServer(rpc, &executionAdmissionServer{store: store})
	return &Receiver{rpc: rpc}, nil
}

type executionAdmissionServer struct {
	executiondecisionv1.UnimplementedExecutionAdmissionServer
	store *access.Store
}

func (s *executionAdmissionServer) AdmitPair(ctx context.Context, req *executiondecisionv1.AdmitPairRequest) (*executiondecisionv1.AdmitPairResponse, error) {
	pair, err := s.store.AdmitExecutionPair(ctx, credential(ctx), req.GetNamespace(), req.GetOwnerId(), req.GetExpectedWorkloadId())
	if err != nil {
		return nil, wireError(err)
	}
	return &executiondecisionv1.AdmitPairResponse{
		AuthorityId: pair.AuthorityID, Namespace: pair.Namespace, OwnerId: pair.OwnerID, WorkloadId: pair.WorkloadID,
	}, nil
}
