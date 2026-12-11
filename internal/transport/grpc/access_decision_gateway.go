package grpctransport

import (
	"context"
	"crypto/tls"
	"crypto/x509"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"
)

const inventoryTokenHeader = "agent-board-inventory-token"

type accessGatewaySource interface {
	access.ScopeSource
	accessCallerSource
	AuthorityID() string
	CheckPushCredential(context.Context, string, identity.Actor, string) error
}

type accessGatewayServer struct {
	decisionv1.UnimplementedGatewayAdmissionServer
	decisionv1.UnimplementedGatewayPushDecisionServer
	source    accessGatewaySource
	inventory access.InventoryAdmitter
}

// NewSelectedGatewayAdmissionServer exposes only Gateway's Access decisions to its enrolled leaf.
func NewSelectedGatewayAdmissionServer(source accessGatewaySource, config *tls.Config, leaf *x509.Certificate, inventory access.InventoryAdmitter) (*AccessReceiver, error) {
	rpc, err := newAccessDecisionRPC(source.AuthorityID(), config, leaf,
		decisionv1.GatewayPushDecision_CheckPushCredential_FullMethodName, decisionv1.GatewayAdmission_AdmitInventory_FullMethodName)
	if err != nil {
		return nil, err
	}
	server := &accessGatewayServer{source: source, inventory: inventory}
	decisionv1.RegisterGatewayAdmissionServer(rpc, server)
	decisionv1.RegisterGatewayPushDecisionServer(rpc, server)
	return &AccessReceiver{rpc: rpc}, nil
}

func (s *accessGatewayServer) Admit(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	return scopedAccessAdmit(ctx, s.source, req)
}

func (s *accessGatewayServer) AdmitInventory(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.InventoryAdmissionResponse, error) {
	tokens := metadata.ValueFromIncomingContext(ctx, inventoryTokenHeader)
	if s.inventory == nil || len(tokens) != 1 || len(tokens[0]) > access.MaxInventoryTokenBytes {
		return nil, errAccessUnauthenticated
	}
	decision, err := s.inventory(ctx, tokens[0], req.GetNamespace())
	if err != nil {
		return nil, accessWireError(err)
	}
	return &decisionv1.InventoryAdmissionResponse{
		AuthorityId: decision.AuthorityID, Namespace: decision.Actor.Namespace, SubjectId: decision.Actor.SubjectID,
	}, nil
}

func (s *accessGatewayServer) CheckPushCredential(ctx context.Context, req *decisionv1.CheckPushCredentialRequest) (*emptypb.Empty, error) {
	// The enrolled Gateway can check the current credential binding of a
	// durable push. This never returns an actor or authenticates a caller.
	owner := identity.Actor{Namespace: req.GetNamespace(), Principal: identity.Principal{
		Kind: identity.Kind(req.GetPrincipalKind()), SubjectID: req.GetSubjectId(),
	}}
	if err := s.source.CheckPushCredential(ctx, s.source.AuthorityID(), owner, req.GetCredentialId()); err != nil {
		return nil, accessWireError(err)
	}
	return &emptypb.Empty{}, nil
}

// GatewayAdmissionClient forwards a decision only to the pinned Access authority.
type GatewayAdmissionClient struct {
	accessScopeClient
	rpc  decisionv1.GatewayAdmissionClient
	push decisionv1.GatewayPushDecisionClient
}

func NewGatewayAdmissionClient(target, authority string, config *tls.Config) (*GatewayAdmissionClient, error) {
	link, err := newAccessDecisionClient(target, authority, config)
	if err != nil {
		return nil, err
	}
	rpc := decisionv1.NewGatewayAdmissionClient(link.conn)
	return &GatewayAdmissionClient{
		accessScopeClient: accessScopeClient{accessDecisionClient: link, admit: rpc.Admit},
		rpc:               rpc, push: decisionv1.NewGatewayPushDecisionClient(link.conn),
	}, nil
}

func (c *GatewayAdmissionClient) AdmitInventory(ctx context.Context, bearer, namespace string) (access.InventoryAdmission, error) {
	call := metadata.NewOutgoingContext(ctx, metadata.Pairs(AuthorityIDHeader, c.authority, inventoryTokenHeader, bearer))
	res, err := c.rpc.AdmitInventory(call, &decisionv1.AdmitRequest{Namespace: namespace},
		grpc.MaxCallSendMsgSize(512), grpc.MaxCallRecvMsgSize(1024))
	if err != nil {
		return access.InventoryAdmission{}, DecodeAccessDecisionError(err)
	}
	return access.InventoryAdmission{AuthorityID: res.GetAuthorityId(), Actor: identity.Actor{
		Namespace: res.GetNamespace(), Principal: identity.Principal{Kind: identity.User, SubjectID: res.GetSubjectId()},
	}}, nil
}

func (c *GatewayAdmissionClient) CheckPushCredential(ctx context.Context, authority string, owner identity.Actor, credentialID string) error {
	if authority != c.authority {
		return errAccessAuthorityMismatch
	}
	call := metadata.NewOutgoingContext(ctx, metadata.Pairs(AuthorityIDHeader, authority))
	_, err := c.push.CheckPushCredential(call, &decisionv1.CheckPushCredentialRequest{
		Namespace: owner.Namespace, PrincipalKind: string(owner.Kind), SubjectId: owner.SubjectID, CredentialId: credentialID,
	}, grpc.MaxCallSendMsgSize(512), grpc.MaxCallRecvMsgSize(128))
	return err
}
