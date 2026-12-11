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

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc/inboxdecisionv1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// NewInboxAdmissionServer exposes only Inbox decisions, to the enrolled client leaf.
func NewInboxAdmissionServer(store *access.Store, config *tls.Config, inboxLeaf *x509.Certificate) (*Receiver, error) {
	if store == nil || config == nil || config.ClientCAs == nil || len(config.Certificates) != 1 ||
		len(config.Certificates[0].Certificate) == 0 || config.GetConfigForClient != nil || config.GetCertificate != nil ||
		config.VerifyConnection != nil || config.VerifyPeerCertificate != nil || inboxLeaf == nil || len(inboxLeaf.Raw) == 0 {
		return nil, errors.New("Inbox admission requires fixed Access TLS, client trust and an enrolled Inbox certificate")
	}
	listenerLeaf, err := x509.ParseCertificate(config.Certificates[0].Certificate[0])
	if err != nil || bytes.Equal(inboxLeaf.RawSubjectPublicKeyInfo, listenerLeaf.RawSubjectPublicKeyInfo) {
		return nil, errors.New("Inbox admission requires a distinct Inbox client certificate")
	}
	config = config.Clone()
	config.ClientAuth = tls.RequireAndVerifyClientCert
	pin := sha256.Sum256(inboxLeaf.Raw)
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || sha256.Sum256(state.VerifiedChains[0][0].Raw) != pin {
			return errors.New("unenrolled Inbox service certificate")
		}
		return nil
	}
	rpc := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)),
		grpc.UnaryInterceptor(requireAuthority(store.AuthorityID())))
	inboxdecisionv1.RegisterInboxAdmissionServer(rpc, &inboxAdmissionServer{store: store})
	return &Receiver{rpc: rpc}, nil
}

type inboxAdmissionServer struct {
	inboxdecisionv1.UnimplementedInboxAdmissionServer
	store *access.Store
}

func (s *inboxAdmissionServer) ListWorkloads(ctx context.Context, req *inboxdecisionv1.ListWorkloadsRequest) (*inboxdecisionv1.ListWorkloadsResponse, error) {
	page, err := s.store.ListInboxWorkloads(ctx, credential(ctx), req.GetNamespace(), access.PageRequest[string]{After: req.GetPageToken(), Size: int(req.GetPageSize())})
	if err != nil {
		return nil, wireError(err)
	}
	return &inboxdecisionv1.ListWorkloadsResponse{WorkloadIds: page.Items, NextPageToken: page.Next}, nil
}

func (s *inboxAdmissionServer) AdmitRegistration(ctx context.Context, req *inboxdecisionv1.AdmitRegistrationRequest) (*inboxdecisionv1.AdmitRegistrationResponse, error) {
	owner, err := s.store.AdmitInboxRegistration(ctx, credential(ctx), req.GetNamespace(), req.GetWorkloadId())
	if err != nil {
		return nil, wireError(err)
	}
	return &inboxdecisionv1.AdmitRegistrationResponse{Namespace: owner.Namespace, WorkloadId: owner.SubjectID}, nil
}

// InboxAdmissionClient forwards the original user bearer over a dedicated, pinned Access connection.
type InboxAdmissionClient struct {
	conn      *grpc.ClientConn
	rpc       inboxdecisionv1.InboxAdmissionClient
	authority string
}

func NewInboxAdmissionClient(target, authority string, config *tls.Config) (*InboxAdmissionClient, error) {
	host, port, err := net.SplitHostPort(target)
	n, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || host == "" || strings.ContainsAny(host, "/\\?#@ \t\r\n") || portErr != nil || n == 0 || authority == "" ||
		config == nil || config.InsecureSkipVerify || config.ServerName == "" || config.RootCAs == nil ||
		len(config.Certificates) != 1 || len(config.Certificates[0].Certificate) == 0 || config.GetClientCertificate != nil {
		return nil, errors.New("Inbox admission requires an explicit Access target, authority and mTLS identity")
	}
	conn, err := grpc.NewClient("passthrough:///"+target, grpc.WithNoProxy(), grpc.WithDisableRetry(),
		grpc.WithTransportCredentials(credentials.NewTLS(config)))
	if err != nil {
		return nil, errUnavailable
	}
	return &InboxAdmissionClient{conn: conn, rpc: inboxdecisionv1.NewInboxAdmissionClient(conn), authority: authority}, nil
}

func (c *InboxAdmissionClient) Close() error { return c.conn.Close() }

func (c *InboxAdmissionClient) decisionContext(ctx context.Context, bearer string) context.Context {
	return metadata.NewOutgoingContext(ctx, metadata.Pairs(AuthorityIDHeader, c.authority, "authorization", "Bearer "+bearer))
}

func (c *InboxAdmissionClient) ListInboxWorkloads(ctx context.Context, bearer, namespace string, page access.PageRequest[string]) (access.Page[string, string], error) {
	// At most 100 IDs of 256 bytes plus cursor and protobuf framing.
	res, err := c.rpc.ListWorkloads(c.decisionContext(ctx, bearer), &inboxdecisionv1.ListWorkloadsRequest{
		Namespace: namespace, PageToken: page.After, PageSize: int32(page.Size),
	}, grpc.MaxCallRecvMsgSize(32<<10))
	if err != nil {
		return access.Page[string, string]{}, err
	}
	return access.Page[string, string]{Items: res.GetWorkloadIds(), Next: res.GetNextPageToken()}, nil
}

func (c *InboxAdmissionClient) AdmitInboxRegistration(ctx context.Context, bearer, namespace, workloadID string) (identity.Actor, error) {
	res, err := c.rpc.AdmitRegistration(c.decisionContext(ctx, bearer), &inboxdecisionv1.AdmitRegistrationRequest{
		Namespace: namespace, WorkloadId: workloadID,
	}, grpc.MaxCallRecvMsgSize(1024))
	if err != nil {
		return identity.Actor{}, err
	}
	if res.GetNamespace() != namespace || res.GetWorkloadId() != workloadID || workloadID == "" {
		return identity.Actor{}, errUnavailable
	}
	return identity.Actor{Namespace: res.GetNamespace(), Principal: identity.Principal{Kind: identity.Workload, SubjectID: res.GetWorkloadId()}}, nil
}
