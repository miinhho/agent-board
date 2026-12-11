package accessrpc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"strconv"
	"strings"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc/decisionv1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/types/known/emptypb"
)

// NewGatewayAdmissionServer enrolls exactly one Gateway client certificate.
// Public Access RPCs still authenticate their own bearer independently.
func NewGatewayAdmissionServer(store *access.Store, config *tls.Config, gatewayLeaf *x509.Certificate) (*Receiver, error) {
	leaf, err := decisionPeer(config, gatewayLeaf)
	if err != nil {
		return nil, err
	}
	base := &gatewayAdmissionServer{store: store, checkPeer: func(ctx context.Context) error {
		return verifyGatewayPeer(ctx, leaf)
	}}
	return newServer(store, config, func(server grpc.ServiceRegistrar) {
		decisionv1.RegisterGatewayAdmissionServer(server, base)
	})
}

// NewSelectedGatewayAdmissionServer reserves an exact mTLS endpoint for
// scoped Gateway decisions and caller discovery, not Access management.
func NewSelectedGatewayAdmissionServer(store *access.Store, config *tls.Config, leaf *x509.Certificate) (*Receiver, error) {
	rpc, err := newPinnedDecisionRPC(store, config, leaf, decisionv1.GatewayPushDecision_CheckPushCredential_FullMethodName)
	if err != nil {
		return nil, err
	}
	decisionv1.RegisterGatewayAdmissionServer(rpc, &gatewayAdmissionServer{store: store})
	decisionv1.RegisterGatewayPushDecisionServer(rpc, &gatewayPushDecisionServer{store: store})
	return &Receiver{rpc: rpc}, nil
}

type gatewayPushDecisionServer struct {
	decisionv1.UnimplementedGatewayPushDecisionServer
	store *access.Store
}

func (s *gatewayPushDecisionServer) CheckPushCredential(ctx context.Context, req *decisionv1.CheckPushCredentialRequest) (*emptypb.Empty, error) {
	owner := identity.Actor{Namespace: req.GetNamespace(), Principal: identity.Principal{
		Kind: identity.Kind(req.GetPrincipalKind()), SubjectID: req.GetSubjectId(),
	}}
	if err := s.store.CheckPushCredential(ctx, s.store.AuthorityID(), owner, req.GetCredentialId()); err != nil {
		return nil, wireError(err)
	}
	return &emptypb.Empty{}, nil
}

func decisionPeer(config *tls.Config, leaf *x509.Certificate) ([sha256.Size]byte, error) {
	if config == nil || config.ClientAuth != tls.VerifyClientCertIfGiven || config.ClientCAs == nil ||
		config.GetConfigForClient != nil || config.GetCertificate != nil || len(config.Certificates) != 1 ||
		len(config.Certificates[0].Certificate) == 0 || leaf == nil {
		return [sha256.Size]byte{}, errors.New("fixed Access TLS, client trust and an enrolled role certificate are required")
	}
	listenerLeaf, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil || len(leaf.Raw) == 0 || bytes.Equal(leaf.RawSubjectPublicKeyInfo, listenerLeaf.RawSubjectPublicKeyInfo) {
		return [sha256.Size]byte{}, errors.New("a distinct role client certificate is required")
	}
	return sha256.Sum256(leaf.Raw), nil
}

type gatewayAdmissionServer struct {
	decisionv1.UnimplementedGatewayAdmissionServer
	store     *access.Store
	checkPeer func(context.Context) error // the legacy shared listener authenticates the role here
}

var errGatewayTrustMismatch = statusReason(codes.Unavailable, "Gateway service trust did not match", "GATEWAY_TRUST_MISMATCH")

func verifyGatewayPeer(ctx context.Context, leaf [sha256.Size]byte) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return errGatewayTrustMismatch
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || sha256.Sum256(info.State.VerifiedChains[0][0].Raw) != leaf {
		return errGatewayTrustMismatch
	}
	return nil
}

func (s *gatewayAdmissionServer) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	if s.checkPeer != nil {
		if err := s.checkPeer(ctx); err != nil {
			return nil, err
		}
	}
	return ReadCaller(ctx, s.store, credential(ctx))
}

func (s *gatewayAdmissionServer) Admit(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	if s.checkPeer != nil {
		if err := s.checkPeer(ctx); err != nil {
			return nil, err
		}
	}
	return scopedAdmit(ctx, s.store, req)
}

func scopedAdmit(ctx context.Context, store *access.Store, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	admission, err := store.Admit(ctx, credential(ctx), req.GetNamespace())
	if err != nil {
		return nil, wireError(err)
	}
	var role decisionv1.NamespaceRole
	switch admission.Role {
	case access.Member:
		role = decisionv1.NamespaceRole_NAMESPACE_ROLE_MEMBER
	case access.Operator:
		role = decisionv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR
	default:
		return nil, errUnavailable
	}
	return &decisionv1.AdmitResponse{
		AuthorityId: admission.AuthorityID, Namespace: admission.Namespace, PrincipalKind: string(admission.Principal.Kind),
		SubjectId: admission.Principal.SubjectID, CredentialId: admission.CredentialID, Role: role,
	}, nil
}

// GatewayAdmissionClient owns one direct mTLS connection to a pinned Access authority.
// A bearer is forwarded only for the single scoped decision, never for service identity.
type GatewayAdmissionClient struct {
	*admissionClient
	rpc  decisionv1.GatewayAdmissionClient
	push decisionv1.GatewayPushDecisionClient
}

type admissionClient struct {
	conn      *grpc.ClientConn
	authority string
	admit     func(context.Context, *decisionv1.AdmitRequest, ...grpc.CallOption) (*decisionv1.AdmitResponse, error)
}

func NewGatewayAdmissionClient(target, authority string, config *tls.Config) (*GatewayAdmissionClient, error) {
	link, err := newAdmissionClient(target, authority, config)
	if err != nil {
		return nil, err
	}
	rpc := decisionv1.NewGatewayAdmissionClient(link.conn)
	link.admit = rpc.Admit
	return &GatewayAdmissionClient{admissionClient: link, rpc: rpc, push: decisionv1.NewGatewayPushDecisionClient(link.conn)}, nil
}

func newAdmissionClient(target, authority string, config *tls.Config) (*admissionClient, error) {
	host, port, err := net.SplitHostPort(target)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, "/\\?#@ \t\r\n") || portErr != nil || n == 0 || authority == "" ||
		config == nil || config.InsecureSkipVerify || config.ServerName == "" || config.RootCAs == nil ||
		len(config.Certificates) != 1 || len(config.Certificates[0].Certificate) == 0 || config.GetClientCertificate != nil {
		return nil, errors.New("an explicit Access target, authority and mTLS identity are required")
	}
	conn, err := grpc.NewClient("passthrough:///"+target, grpc.WithNoProxy(), grpc.WithDisableRetry(),
		grpc.WithTransportCredentials(credentials.NewTLS(config)))
	if err != nil {
		return nil, errUnavailable
	}
	return &admissionClient{conn: conn, authority: authority}, nil
}

func (c *admissionClient) Close() error { return c.conn.Close() }

func (c *admissionClient) requestContext(ctx context.Context, bearer string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(AuthorityIDHeader, c.authority, "authorization", "Bearer "+bearer))
}

func (c *GatewayAdmissionClient) GetCaller(ctx context.Context, bearer string) (*accessv1.GetCallerResponse, error) {
	return c.rpc.GetCaller(c.requestContext(ctx, bearer), &accessv1.GetCallerRequest{})
}

func (c *GatewayAdmissionClient) CheckPushCredential(ctx context.Context, authority string, owner identity.Actor, credentialID string) error {
	if authority != c.authority {
		return errAuthorityMismatch
	}
	call := metadata.NewOutgoingContext(ctx, metadata.Pairs(AuthorityIDHeader, authority))
	_, err := c.push.CheckPushCredential(call, &decisionv1.CheckPushCredentialRequest{
		Namespace: owner.Namespace, PrincipalKind: string(owner.Kind), SubjectId: owner.SubjectID, CredentialId: credentialID,
	}, grpc.MaxCallSendMsgSize(512), grpc.MaxCallRecvMsgSize(128))
	return err
}

func (c *admissionClient) Admit(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	res, err := c.admit(c.requestContext(ctx, bearer), &decisionv1.AdmitRequest{Namespace: namespace},
		grpc.MaxCallSendMsgSize(512), grpc.MaxCallRecvMsgSize(2048))
	if err != nil {
		return access.Admission{}, err
	}
	principal := identity.Principal{Kind: identity.Kind(res.GetPrincipalKind()), SubjectID: res.GetSubjectId()}
	if res.GetAuthorityId() != c.authority || res.GetNamespace() != namespace || !principal.Valid() || res.GetCredentialId() == "" {
		return access.Admission{}, errUnavailable
	}
	var role access.Role
	switch res.GetRole() {
	case decisionv1.NamespaceRole_NAMESPACE_ROLE_MEMBER:
		role = access.Member
	case decisionv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR:
		role = access.Operator
	default:
		return access.Admission{}, errUnavailable
	}
	return access.Admission{Caller: access.Caller{AuthorityID: c.authority, Principal: principal, CredentialID: res.GetCredentialId()}, Namespace: namespace, Role: role}, nil
}
