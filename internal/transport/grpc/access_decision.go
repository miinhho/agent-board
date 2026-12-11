package grpctransport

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

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ScopeSource evaluates the presented bearer against current Access state.
type ScopeSource interface {
	Admit(context.Context, string, string) (access.Admission, error)
}

var errAccessAdmissionUnavailable = status.Error(codes.Unavailable, "Access admission unavailable")

func DecideScope(ctx context.Context, source ScopeSource, authority, bearer, namespace string) (access.Admission, error) {
	decision, err := ReadScope(ctx, source, authority, bearer, namespace)
	if err != nil {
		return access.Admission{}, AccessAdmissionError(ctx, err)
	}
	return decision, nil
}

// ReadScope returns typed admission outcomes for both HTTP and gRPC ingress.
// A decision from any other authority or namespace is an outage, not a denial.
func ReadScope(ctx context.Context, source ScopeSource, authority, bearer, namespace string) (access.Admission, error) {
	if !identity.ValidNamespace(namespace) {
		return access.Admission{}, access.ErrInvalidArgument
	}
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	admission, err := source.Admit(call, bearer, namespace)
	if call.Err() != nil {
		return access.Admission{}, call.Err()
	}
	if err != nil {
		return access.Admission{}, DecodeAccessDecisionError(err)
	}
	if !matchesAccessScope(admission, authority, namespace) {
		return access.Admission{}, access.ErrAuthorityMismatch
	}
	return admission, nil
}

func matchesAccessScope(admission access.Admission, authority, namespace string) bool {
	return admission.AuthorityID == authority && admission.Namespace == namespace && admission.Principal.Valid() &&
		admission.CredentialID != "" && (admission.Role == access.Member || admission.Role == access.Operator)
}

func WithDecision(ctx context.Context, decision access.Admission) context.Context {
	return rpcauth.WithScopedActor(ctx, identity.Actor{Principal: decision.Principal, Namespace: decision.Namespace}, decision.Role == access.Operator)
}

func AccessAdmissionError(ctx context.Context, err error) error {
	switch ctx.Err() {
	case context.Canceled:
		return status.Error(codes.Canceled, "caller canceled admission")
	case context.DeadlineExceeded:
		return status.Error(codes.DeadlineExceeded, "caller admission deadline expired")
	}
	switch {
	case errors.Is(err, access.ErrUnauthenticated) || status.Code(err) == codes.Unauthenticated:
		return status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	case errors.Is(err, access.ErrPermissionDenied) || status.Code(err) == codes.PermissionDenied:
		return status.Error(codes.PermissionDenied, identity.ErrNamespaceDenied.Error())
	case errors.Is(err, access.ErrInvalidArgument) || status.Code(err) == codes.InvalidArgument:
		return status.Error(codes.InvalidArgument, identity.ErrInvalidNamespace.Error())
	default:
		return errAccessAdmissionUnavailable
	}
}

// Decision listeners enroll one exact client leaf and never expose Access management.
func newAccessDecisionRPC(authority string, config *tls.Config, leaf *x509.Certificate, bearerlessMethod string) (*grpc.Server, error) {
	if authority == "" || config == nil || config.ClientCAs == nil || len(config.Certificates) != 1 ||
		len(config.Certificates[0].Certificate) == 0 || config.GetConfigForClient != nil || config.GetCertificate != nil ||
		config.VerifyConnection != nil || config.VerifyPeerCertificate != nil || leaf == nil || len(leaf.Raw) == 0 {
		return nil, errors.New("fixed Access TLS, client trust and an enrolled role certificate are required")
	}
	listenerLeaf, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil || bytes.Equal(leaf.RawSubjectPublicKeyInfo, listenerLeaf.RawSubjectPublicKeyInfo) {
		return nil, errors.New("a distinct role client certificate is required")
	}
	config = config.Clone()
	config.ClientAuth = tls.RequireAndVerifyClientCert
	config.SessionTicketsDisabled = true
	pin := sha256.Sum256(leaf.Raw)
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || sha256.Sum256(state.VerifiedChains[0][0].Raw) != pin {
			return errors.New("unenrolled role certificate")
		}
		return nil
	}
	return grpc.NewServer(grpc.Creds(credentials.NewTLS(config)), grpc.WaitForHandlers(true),
		grpc.UnaryInterceptor(requireAccessAuthority(authority, bearerlessMethod))), nil
}

type accessDecisionClient struct {
	conn      *grpc.ClientConn
	authority string
}

func newAccessDecisionClient(target, authority string, config *tls.Config) (*accessDecisionClient, error) {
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
		return nil, errAccessUnavailable
	}
	return &accessDecisionClient{conn: conn, authority: authority}, nil
}

func (c *accessDecisionClient) Close() error        { return c.conn.Close() }
func (c *accessDecisionClient) AuthorityID() string { return c.authority }

func (c *accessDecisionClient) requestContext(ctx context.Context, bearer string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(AuthorityIDHeader, c.authority, "authorization", "Bearer "+bearer))
}

func scopedAccessAdmit(ctx context.Context, source ScopeSource, req *decisionv1.AdmitRequest) (*decisionv1.AdmitResponse, error) {
	admission, err := source.Admit(ctx, accessCredential(ctx), req.GetNamespace())
	if err != nil {
		return nil, accessWireError(err)
	}
	var role decisionv1.NamespaceRole
	switch admission.Role {
	case access.Member:
		role = decisionv1.NamespaceRole_NAMESPACE_ROLE_MEMBER
	case access.Operator:
		role = decisionv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR
	default:
		return nil, errAccessUnavailable
	}
	return &decisionv1.AdmitResponse{
		AuthorityId: admission.AuthorityID, Namespace: admission.Namespace, PrincipalKind: string(admission.Principal.Kind),
		SubjectId: admission.Principal.SubjectID, CredentialId: admission.CredentialID, Role: role,
	}, nil
}

type accessScopeClient struct {
	*accessDecisionClient
	admit func(context.Context, *decisionv1.AdmitRequest, ...grpc.CallOption) (*decisionv1.AdmitResponse, error)
}

func (c *accessScopeClient) Admit(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	res, err := c.admit(c.requestContext(ctx, bearer), &decisionv1.AdmitRequest{Namespace: namespace},
		grpc.MaxCallSendMsgSize(512), grpc.MaxCallRecvMsgSize(2048))
	if err != nil {
		return access.Admission{}, err
	}
	var role access.Role
	switch res.GetRole() {
	case decisionv1.NamespaceRole_NAMESPACE_ROLE_MEMBER:
		role = access.Member
	case decisionv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR:
		role = access.Operator
	}
	decision := access.Admission{Caller: access.Caller{
		AuthorityID: res.GetAuthorityId(), CredentialID: res.GetCredentialId(),
		Principal: identity.Principal{Kind: identity.Kind(res.GetPrincipalKind()), SubjectID: res.GetSubjectId()},
	}, Namespace: res.GetNamespace(), Role: role}
	if !matchesAccessScope(decision, c.authority, namespace) {
		return access.Admission{}, errAccessUnavailable
	}
	return decision, nil
}
