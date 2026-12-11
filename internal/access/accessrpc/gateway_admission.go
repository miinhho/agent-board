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
)

// NewGatewayAdmissionServer enrolls exactly one Gateway client certificate.
// Public Access RPCs still authenticate their own bearer independently.
func NewGatewayAdmissionServer(store *access.Store, config *tls.Config, gatewayLeaf *x509.Certificate) (*Receiver, error) {
	if config == nil || config.ClientAuth != tls.VerifyClientCertIfGiven || config.ClientCAs == nil ||
		config.GetConfigForClient != nil || config.GetCertificate != nil || len(config.Certificates) != 1 ||
		len(config.Certificates[0].Certificate) == 0 || gatewayLeaf == nil {
		return nil, errors.New("fixed Access TLS, client trust and an enrolled Gateway certificate are required")
	}
	listenerLeaf, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil || len(gatewayLeaf.Raw) == 0 || bytes.Equal(gatewayLeaf.RawSubjectPublicKeyInfo, listenerLeaf.RawSubjectPublicKeyInfo) {
		return nil, errors.New("a distinct Gateway client certificate is required")
	}
	return newServer(store, config, &gatewayAdmissionServer{store: store, leaf: sha256.Sum256(gatewayLeaf.Raw)})
}

type gatewayAdmissionServer struct {
	decisionv1.UnimplementedGatewayAdmissionServer
	store *access.Store
	leaf  [sha256.Size]byte
}

var errGatewayTrustMismatch = statusReason(codes.Unavailable, "Gateway service trust did not match", "GATEWAY_TRUST_MISMATCH")

func (s *gatewayAdmissionServer) checkPeer(ctx context.Context) error {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return errGatewayTrustMismatch
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(info.State.VerifiedChains) == 0 || sha256.Sum256(info.State.VerifiedChains[0][0].Raw) != s.leaf {
		return errGatewayTrustMismatch
	}
	return nil
}

func (s *gatewayAdmissionServer) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	if err := s.checkPeer(ctx); err != nil {
		return nil, err
	}
	return ReadCaller(ctx, s.store, credential(ctx))
}

func (s *gatewayAdmissionServer) Admit(ctx context.Context, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	if err := s.checkPeer(ctx); err != nil {
		return nil, err
	}
	admission, err := s.store.Admit(ctx, credential(ctx), req.GetNamespace())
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
	conn      *grpc.ClientConn
	rpc       decisionv1.GatewayAdmissionClient
	authority string
}

func NewGatewayAdmissionClient(target, authority string, config *tls.Config) (*GatewayAdmissionClient, error) {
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
	return &GatewayAdmissionClient{conn: conn, rpc: decisionv1.NewGatewayAdmissionClient(conn), authority: authority}, nil
}

func (c *GatewayAdmissionClient) Close() error { return c.conn.Close() }

func (c *GatewayAdmissionClient) requestContext(ctx context.Context, bearer string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(AuthorityIDHeader, c.authority, "authorization", "Bearer "+bearer))
}

func (c *GatewayAdmissionClient) GetCaller(ctx context.Context, bearer string) (*accessv1.GetCallerResponse, error) {
	return c.rpc.GetCaller(c.requestContext(ctx, bearer), &accessv1.GetCallerRequest{})
}

func (c *GatewayAdmissionClient) Admit(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	res, err := c.rpc.Admit(c.requestContext(ctx, bearer), &decisionv1.AdmitRequest{Namespace: namespace},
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
