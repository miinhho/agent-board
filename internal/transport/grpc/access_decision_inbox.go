package grpctransport

import (
	"context"
	"crypto/tls"
	"crypto/x509"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/inboxdecisionv1"
	"google.golang.org/grpc"
)

type accessInboxSource interface {
	AuthorityID() string
	AdmitInbox(context.Context, string, string) (access.InboxAdmission, error)
	GetInboxCaller(context.Context, string) (access.InboxCaller, error)
	ListInboxWorkloads(context.Context, string, string, access.PageRequest[string]) (access.Page[string, string], error)
	AdmitInboxRegistration(context.Context, string, string, string) (identity.Actor, error)
}

// NewInboxAdmissionServer exposes only Inbox decisions to its enrolled leaf.
func NewInboxAdmissionServer(source accessInboxSource, config *tls.Config, leaf *x509.Certificate) (*AccessReceiver, error) {
	rpc, err := newAccessDecisionRPC(source.AuthorityID(), config, leaf, "")
	if err != nil {
		return nil, err
	}
	inboxdecisionv1.RegisterInboxAdmissionServer(rpc, &accessInboxServer{source: source})
	return &AccessReceiver{rpc: rpc}, nil
}

type accessInboxServer struct {
	inboxdecisionv1.UnimplementedInboxAdmissionServer
	source accessInboxSource
}

func (s *accessInboxServer) AdmitNamespace(ctx context.Context, req *inboxdecisionv1.AdmitNamespaceRequest) (*inboxdecisionv1.AdmitNamespaceResponse, error) {
	decision, err := s.source.AdmitInbox(ctx, accessCredential(ctx), req.GetNamespace())
	if err != nil {
		return nil, accessWireError(err)
	}
	var role inboxdecisionv1.NamespaceRole
	switch decision.Role {
	case access.Member:
		role = inboxdecisionv1.NamespaceRole_NAMESPACE_ROLE_MEMBER
	case access.Operator:
		role = inboxdecisionv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR
	default:
		return nil, errAccessUnavailable
	}
	return &inboxdecisionv1.AdmitNamespaceResponse{AuthorityId: decision.AuthorityID, Namespace: decision.Actor.Namespace,
		PrincipalKind: string(decision.Actor.Kind), SubjectId: decision.Actor.SubjectID, Role: role}, nil
}

func (s *accessInboxServer) GetInboxCaller(ctx context.Context, _ *inboxdecisionv1.GetInboxCallerRequest) (*inboxdecisionv1.GetInboxCallerResponse, error) {
	caller, err := s.source.GetInboxCaller(ctx, accessCredential(ctx))
	if err != nil {
		return nil, accessWireError(err)
	}
	return &inboxdecisionv1.GetInboxCallerResponse{AuthorityId: caller.AuthorityID, PrincipalKind: string(caller.Principal.Kind),
		SubjectId: caller.Principal.SubjectID, Namespaces: caller.Namespaces}, nil
}

func (s *accessInboxServer) ListWorkloads(ctx context.Context, req *inboxdecisionv1.ListWorkloadsRequest) (*inboxdecisionv1.ListWorkloadsResponse, error) {
	page, err := s.source.ListInboxWorkloads(ctx, accessCredential(ctx), req.GetNamespace(), access.PageRequest[string]{After: req.GetPageToken(), Size: int(req.GetPageSize())})
	if err != nil {
		return nil, accessWireError(err)
	}
	return &inboxdecisionv1.ListWorkloadsResponse{WorkloadIds: page.Items, NextPageToken: page.Next}, nil
}

func (s *accessInboxServer) AdmitRegistration(ctx context.Context, req *inboxdecisionv1.AdmitRegistrationRequest) (*inboxdecisionv1.AdmitRegistrationResponse, error) {
	owner, err := s.source.AdmitInboxRegistration(ctx, accessCredential(ctx), req.GetNamespace(), req.GetWorkloadId())
	if err != nil {
		return nil, accessWireError(err)
	}
	return &inboxdecisionv1.AdmitRegistrationResponse{Namespace: owner.Namespace, WorkloadId: owner.SubjectID}, nil
}

// InboxAdmissionClient forwards the original bearer over a dedicated, pinned Access connection.
type InboxAdmissionClient struct {
	*accessDecisionClient
	rpc inboxdecisionv1.InboxAdmissionClient
}

func NewInboxAdmissionClient(target, authority string, config *tls.Config) (*InboxAdmissionClient, error) {
	link, err := newAccessDecisionClient(target, authority, config)
	if err != nil {
		return nil, err
	}
	return &InboxAdmissionClient{accessDecisionClient: link, rpc: inboxdecisionv1.NewInboxAdmissionClient(link.conn)}, nil
}

func (c *InboxAdmissionClient) AdmitInbox(ctx context.Context, bearer, namespace string) (access.InboxAdmission, error) {
	res, err := c.rpc.AdmitNamespace(c.requestContext(ctx, bearer), &inboxdecisionv1.AdmitNamespaceRequest{Namespace: namespace},
		grpc.MaxCallRecvMsgSize(1024))
	if err != nil {
		return access.InboxAdmission{}, err
	}
	var role access.Role
	switch res.GetRole() {
	case inboxdecisionv1.NamespaceRole_NAMESPACE_ROLE_MEMBER:
		role = access.Member
	case inboxdecisionv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR:
		role = access.Operator
	default:
		return access.InboxAdmission{}, errAccessUnavailable
	}
	actor := identity.Actor{Namespace: res.GetNamespace(), Principal: identity.Principal{SubjectID: res.GetSubjectId(), Kind: identity.Kind(res.GetPrincipalKind())}}
	if res.GetAuthorityId() != c.authority || actor.Namespace != namespace || !actor.Valid() {
		return access.InboxAdmission{}, errAccessUnavailable
	}
	return access.InboxAdmission{AuthorityID: c.authority, Role: role, Actor: actor}, nil
}

func (c *InboxAdmissionClient) GetInboxCaller(ctx context.Context, bearer string) (access.InboxCaller, error) {
	res, err := c.rpc.GetInboxCaller(c.requestContext(ctx, bearer), &inboxdecisionv1.GetInboxCallerRequest{})
	if err != nil {
		return access.InboxCaller{}, err
	}
	principal := identity.Principal{Kind: identity.Kind(res.GetPrincipalKind()), SubjectID: res.GetSubjectId()}
	if res.GetAuthorityId() != c.authority || !principal.Valid() {
		return access.InboxCaller{}, errAccessUnavailable
	}
	return access.InboxCaller{AuthorityID: c.authority, Namespaces: res.GetNamespaces(), Principal: principal}, nil
}

func (c *InboxAdmissionClient) ListInboxWorkloads(ctx context.Context, bearer, namespace string, page access.PageRequest[string]) (access.Page[string, string], error) {
	// At most 100 IDs of 256 bytes plus cursor and protobuf framing.
	res, err := c.rpc.ListWorkloads(c.requestContext(ctx, bearer), &inboxdecisionv1.ListWorkloadsRequest{
		Namespace: namespace, PageToken: page.After, PageSize: int32(page.Size),
	}, grpc.MaxCallRecvMsgSize(32<<10))
	if err != nil {
		return access.Page[string, string]{}, err
	}
	return access.Page[string, string]{Items: res.GetWorkloadIds(), Next: res.GetNextPageToken()}, nil
}

func (c *InboxAdmissionClient) AdmitInboxRegistration(ctx context.Context, bearer, namespace, workloadID string) (identity.Actor, error) {
	res, err := c.rpc.AdmitRegistration(c.requestContext(ctx, bearer), &inboxdecisionv1.AdmitRegistrationRequest{
		Namespace: namespace, WorkloadId: workloadID,
	}, grpc.MaxCallRecvMsgSize(1024))
	if err != nil {
		return identity.Actor{}, err
	}
	if res.GetNamespace() != namespace || res.GetWorkloadId() != workloadID || workloadID == "" {
		return identity.Actor{}, errAccessUnavailable
	}
	return identity.Actor{Namespace: res.GetNamespace(), Principal: identity.Principal{Kind: identity.Workload, SubjectID: res.GetWorkloadId()}}, nil
}
