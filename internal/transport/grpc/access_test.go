package grpctransport_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"math/big"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	accessstorage "github.com/miinhho/agent-board/internal/access/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestAccessManagementTLSUsesCurrentAuthorityAfterRestart(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "access.sqlite")
	store := openStore(t, ctx, path)
	adminBearer := bootstrap(t, ctx, store)
	authority := store.AuthorityID()
	serverTLS, clientTLS := testTLS(t)
	address, stop := serve(t, store, serverTLS)
	conn := dial(t, address, credentials.NewTLS(clientTLS))
	caller, manage := accessv1.NewAccessServiceClient(conn), accessv1.NewAccessManagementServiceClient(conn)
	admin := outgoing(ctx, authority, adminBearer)
	alice := userKey("alice")
	adminKey := userKey("first-admin")

	identityReply, err := caller.GetCaller(admin, &accessv1.GetCallerRequest{})
	check(t, err)
	if identityReply.GetAuthorityId() != authority || identityReply.GetSubjectId() != adminKey.GetSubjectId() ||
		identityReply.GetPrincipalKind() != "user" || !identityReply.GetAccessAdmin() || len(identityReply.GetNamespaces()) != 0 || len(identityReply.GetAdmissions()) != 0 {
		t.Fatalf("wrong namespace-free admin identity: %v", identityReply)
	}

	_, err = manage.CreatePrincipal(admin, &accessv1.CreatePrincipalRequest{RequestId: "create-alice", Principal: alice})
	check(t, err)
	for _, namespace := range []string{"red", "blue"} {
		_, err = manage.CreateNamespace(admin, &accessv1.CreateNamespaceRequest{RequestId: "create-" + namespace, Namespace: namespace})
		check(t, err)
		_, err = manage.SetAssignment(admin, &accessv1.SetAssignmentRequest{RequestId: "set-" + namespace, Principal: alice, Namespace: namespace, Role: accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR})
		check(t, err)
	}
	first := issue(t, manage, admin, alice, "first")
	second := issue(t, manage, admin, alice, "second")
	aliceCtx := outgoing(ctx, authority, first.GetBearer())

	p, err := manage.ListPrincipals(admin, &accessv1.ListPrincipalsRequest{Namespace: "red", PageSize: 1})
	check(t, err)
	if p.GetAuthorityId() != authority || len(p.GetPrincipals()) != 1 || !proto.Equal(p.GetPrincipals()[0].GetPrincipal(), alice) || p.GetNextPrincipal() != nil {
		t.Fatalf("namespace filter did not find Alice: %v", p)
	}
	_, err = manage.ListPrincipals(admin, &accessv1.ListPrincipalsRequest{AfterPrincipal: &accessv1.PrincipalKey{}})
	wantStatus(t, err, codes.InvalidArgument, "")
	_, err = manage.ListNamespaces(admin, &accessv1.ListNamespacesRequest{PageSize: 101})
	wantStatus(t, err, codes.InvalidArgument, "")
	n, err := manage.ListNamespaces(admin, &accessv1.ListNamespacesRequest{PageSize: 1})
	check(t, err)
	next, err := manage.ListNamespaces(admin, &accessv1.ListNamespacesRequest{PageSize: 1, AfterNamespace: n.GetNextNamespace()})
	check(t, err)
	if !slices.Equal(n.GetNamespaces(), []string{"blue"}) || n.GetNextNamespace() != "blue" ||
		!slices.Equal(next.GetNamespaces(), []string{"red"}) || next.GetNextNamespace() != "" {
		t.Fatalf("namespace pagination failed: %v, %v", n, next)
	}
	detailReq := &accessv1.GetPrincipalRequest{Principal: alice, AssignmentPageSize: 1, CredentialPageSize: 1}
	detail, err := manage.GetPrincipal(admin, detailReq)
	check(t, err)
	if detail.GetAuthorityId() != authority || !proto.Equal(detail.GetPrincipal().GetPrincipal(), alice) ||
		len(detail.GetAssignments()) != 1 || detail.GetNextNamespace() != "blue" || len(detail.GetCredentials()) != 1 || detail.GetNextCredentialId() == "" {
		t.Fatalf("wrong bookmarked principal detail: %v", detail)
	}
	detailTail, err := manage.GetPrincipal(admin, &accessv1.GetPrincipalRequest{Principal: alice, AfterNamespace: detail.GetNextNamespace(), AfterCredentialId: detail.GetNextCredentialId()})
	check(t, err)
	if len(detailTail.GetAssignments()) != 1 || detailTail.GetAssignments()[0].GetNamespace() != "red" ||
		len(detailTail.GetCredentials()) != 1 || detailTail.GetCredentials()[0].GetId() == detail.GetCredentials()[0].GetId() {
		t.Fatalf("wrong principal continuation: %v", detailTail)
	}
	red, err := manage.GetNamespace(admin, &accessv1.GetNamespaceRequest{Namespace: "red"})
	check(t, err)
	if len(red.GetAssignments()) != 1 || !proto.Equal(red.GetAssignments()[0].GetPrincipal(), alice) {
		t.Fatalf("wrong namespace detail: %v", red)
	}
	firstReceiptReq := &accessv1.GetManagementReceiptRequest{Key: first.GetReceipt().GetEvent().GetKey()}
	_, err = manage.GetPrincipal(aliceCtx, detailReq)
	wantStatus(t, err, codes.PermissionDenied, "")
	_, err = manage.GetManagementReceipt(aliceCtx, firstReceiptReq)
	wantStatus(t, err, codes.PermissionDenied, "")
	_, err = manage.CreateNamespace(aliceCtx, &accessv1.CreateNamespaceRequest{RequestId: "operator-write", Namespace: "forbidden"})
	wantStatus(t, err, codes.PermissionDenied, "")

	_, err = manage.SetAdmin(admin, &accessv1.SetAdminRequest{RequestId: "grant-admin", Principal: alice, AccessAdmin: new(true)})
	check(t, err)
	_, err = manage.GetManagementReceipt(aliceCtx, firstReceiptReq)
	check(t, err)
	demotion, err := manage.SetAdmin(admin, &accessv1.SetAdminRequest{RequestId: "demote-admin", Principal: alice, AccessAdmin: new(false)})
	check(t, err)
	result := demotion.GetReceipt().GetEvent().GetResult()
	if result.AccessAdmin == nil || result.GetAccessAdmin() {
		t.Fatal("false admin privilege lost its presence in the audit result")
	}
	_, err = manage.GetPrincipal(aliceCtx, detailReq)
	wantStatus(t, err, codes.PermissionDenied, "")
	checkMalformedManagement(t, manage, admin, alice, codes.InvalidArgument)
	checkMalformedManagement(t, manage, aliceCtx, alice, codes.PermissionDenied)
	_, err = manage.RevokeCredential(admin, &accessv1.RevokeCredentialRequest{RequestId: "revoke-last", Principal: adminKey, CredentialId: "bootstrap-credential"})
	wantStatus(t, err, codes.FailedPrecondition, "LAST_ADMIN", adminBearer)

	_, err = manage.SetAssignment(admin, &accessv1.SetAssignmentRequest{RequestId: "invalid-role", Principal: alice, Namespace: "red", Role: 99})
	wantStatus(t, err, codes.InvalidArgument, "")
	downgrade, err := manage.SetAssignment(admin, &accessv1.SetAssignmentRequest{RequestId: "downgrade", Principal: alice, Namespace: "red", Role: accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER})
	check(t, err)
	one, err := caller.GetCaller(aliceCtx, &accessv1.GetCallerRequest{})
	check(t, err)
	if one.GetAccessAdmin() || !slices.Equal(one.GetNamespaces(), []string{"blue", "red"}) ||
		len(one.GetAdmissions()) != 2 || one.GetAdmissions()[0].GetRole() != accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR ||
		one.GetAdmissions()[1].GetRole() != accessv1.NamespaceRole_NAMESPACE_ROLE_MEMBER {
		t.Fatalf("current scoped admission is wrong: %v", one)
	}
	_, err = manage.RemoveAssignment(admin, &accessv1.RemoveAssignmentRequest{RequestId: "remove-red", Principal: alice, Namespace: "red"})
	check(t, err)
	firstID := first.GetReceipt().GetEvent().GetResult().GetCredential().GetId()
	_, err = manage.RevokeCredential(admin, &accessv1.RevokeCredentialRequest{RequestId: "revoke-first", Principal: alice, CredentialId: firstID})
	check(t, err)

	// Lose the acknowledgment at the client after invoking the real server.
	lostConn := dial(t, address, credentials.NewTLS(clientTLS), grpc.WithUnaryInterceptor(
		func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
				return err
			}
			return status.Error(codes.Unavailable, "test discarded the response")
		},
	))
	lostReq := &accessv1.IssueCredentialRequest{RequestId: "lost", Principal: alice, Label: "orphan"}
	_, err = accessv1.NewAccessManagementServiceClient(lostConn).IssueCredential(admin, lostReq)
	wantStatus(t, err, codes.Unavailable, "")
	lostKey := &accessv1.ManagementReceiptKey{
		RequestId: "lost", Operation: accessv1.ManagementOperation_MANAGEMENT_OPERATION_ISSUE_CREDENTIAL,
		Target: &accessv1.ManagementTarget{Target: &accessv1.ManagementTarget_Principal{Principal: alice}},
	}
	_, err = manage.GetManagementReceipt(admin, &accessv1.GetManagementReceiptRequest{Key: &accessv1.ManagementReceiptKey{
		RequestId: "lost", Operation: lostKey.GetOperation(), Target: &accessv1.ManagementTarget{Target: &accessv1.ManagementTarget_Principal{Principal: adminKey}},
	}})
	wantStatus(t, err, codes.NotFound, "OUTCOME_UNKNOWN")
	_, err = manage.GetManagementReceipt(admin, &accessv1.GetManagementReceiptRequest{Key: &accessv1.ManagementReceiptKey{
		RequestId: "lost", Operation: lostKey.GetOperation(), Target: &accessv1.ManagementTarget{Target: &accessv1.ManagementTarget_Assignment{Assignment: &accessv1.AssignmentTarget{Principal: alice}}},
	}})
	wantStatus(t, err, codes.InvalidArgument, "")

	check(t, store.Close())
	_, err = caller.GetCaller(admin, &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unavailable, "", adminBearer, path)
	stop()
	store = openStore(t, ctx, path)
	resumedAddress, _ := serve(t, store, serverTLS)
	conn = dial(t, resumedAddress, credentials.NewTLS(clientTLS))
	caller, manage = accessv1.NewAccessServiceClient(conn), accessv1.NewAccessManagementServiceClient(conn)
	_, err = caller.GetCaller(aliceCtx, &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unauthenticated, "", first.GetBearer())
	checkMalformedManagement(t, manage, aliceCtx, alice, codes.Unauthenticated)
	secondCtx := outgoing(ctx, authority, second.GetBearer())
	two, err := caller.GetCaller(secondCtx, &accessv1.GetCallerRequest{})
	check(t, err)
	if two.GetAuthorityId() != authority || !slices.Equal(two.GetNamespaces(), []string{"blue"}) || len(two.GetAdmissions()) != 1 ||
		two.GetAdmissions()[0].GetRole() != accessv1.NamespaceRole_NAMESPACE_ROLE_OPERATOR {
		t.Fatalf("effective admissions after restart are wrong: %v", two)
	}
	r, err := manage.GetManagementReceipt(admin, &accessv1.GetManagementReceiptRequest{Key: downgrade.GetReceipt().GetEvent().GetKey()})
	check(t, err)
	if !proto.Equal(r.GetReceipt(), downgrade.GetReceipt()) {
		t.Fatal("new current state replaced the old exact receipt")
	}
	found, err := manage.GetManagementReceipt(admin, &accessv1.GetManagementReceiptRequest{Key: lostKey})
	check(t, err)
	replay, err := manage.IssueCredential(admin, lostReq)
	check(t, err)
	if replay.Bearer != nil || found.GetReceipt().GetEvent().GetResult().GetCredential().GetId() == "" || !proto.Equal(found.GetReceipt(), replay.GetReceipt()) {
		t.Fatal("lost issuance did not reconcile to one metadata-only receipt")
	}
	_, err = manage.IssueCredential(admin, &accessv1.IssueCredentialRequest{RequestId: "lost", Principal: alice, Label: "different"})
	wantStatus(t, err, codes.AlreadyExists, "")
	_, err = manage.RevokeCredential(admin, &accessv1.RevokeCredentialRequest{RequestId: "revoke-orphan", Principal: alice, CredentialId: found.GetReceipt().GetEvent().GetResult().GetCredential().GetId()})
	check(t, err)
	audit, err := manage.ListAudit(admin, &accessv1.ListAuditRequest{AfterSequence: found.GetReceipt().GetEvent().GetSequence(), PageSize: 1})
	check(t, err)
	if len(audit.GetEvents()) != 1 || !proto.Equal(audit.GetEvents()[0].GetActor(), adminKey) ||
		audit.GetEvents()[0].GetKey().GetTarget().GetCredential().GetCredentialId() != found.GetReceipt().GetEvent().GetResult().GetCredential().GetId() {
		t.Fatalf("wrong exact target in the audit: %v", audit)
	}
	_, err = manage.DisablePrincipal(admin, &accessv1.DisablePrincipalRequest{RequestId: "disable-alice", Principal: alice})
	check(t, err)
	_, err = caller.GetCaller(secondCtx, &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unauthenticated, "", second.GetBearer())
}

func TestAccessReceiverRequiresTLSAndAuthorityPinBeforeAuthorization(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := openStore(t, ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	other := openStore(t, ctx, filepath.Join(t.TempDir(), "other.sqlite"))
	bearer := bootstrap(t, ctx, store)
	serverTLS, clientTLS := testTLS(t)
	address, _ := serve(t, store, serverTLS)
	caller := accessv1.NewAccessServiceClient(dial(t, address, credentials.NewTLS(clientTLS)))
	plain := accessv1.NewAccessServiceClient(dial(t, address, insecure.NewCredentials()))
	authority := store.AuthorityID()
	digest := sha256.Sum256([]byte(bearer))
	secrets := []string{bearer, authority, other.AuthorityID(), hex.EncodeToString(digest[:]), base64.StdEncoding.EncodeToString(digest[:])}
	wrong := outgoing(ctx, other.AuthorityID(), bearer)
	var trailer metadata.MD
	_, err := caller.GetCaller(wrong, &accessv1.GetCallerRequest{}, grpc.Trailer(&trailer))
	wantStatus(t, err, codes.Unavailable, "AUTHORITY_MISMATCH", secrets...)
	rejectSecrets(t, trailer, secrets)
	_, err = caller.GetCaller(ctx, &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unavailable, "AUTHORITY_MISMATCH", secrets...)
	_, err = caller.GetCaller(metadata.AppendToOutgoingContext(outgoing(ctx, authority, bearer), grpctransport.AuthorityIDHeader, authority), &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unavailable, "AUTHORITY_MISMATCH", secrets...)
	_, err = caller.GetCaller(outgoing(ctx, authority, "not-a-credential"), &accessv1.GetCallerRequest{}, grpc.Trailer(&trailer))
	wantStatus(t, err, codes.Unauthenticated, "", append(secrets, "not-a-credential")...)
	rejectSecrets(t, trailer, secrets)
	_, err = caller.GetCaller(metadata.AppendToOutgoingContext(outgoing(ctx, authority, bearer), "authorization", "Bearer "+bearer), &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unauthenticated, "", secrets...)
	_, err = plain.GetCaller(outgoing(ctx, authority, bearer), &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unavailable, "", secrets...)
	conn := dial(t, address, credentials.NewTLS(clientTLS))
	err = conn.Invoke(outgoing(ctx, authority, bearer), "/access.v1.AccessManagementService/Bootstrap", &emptypb.Empty{}, &emptypb.Empty{})
	wantStatus(t, err, codes.Unimplemented, "", secrets...)
}

func issue(t *testing.T, client accessv1.AccessManagementServiceClient, ctx context.Context, p *accessv1.PrincipalKey, name string) *accessv1.IssueCredentialResponse {
	t.Helper()
	at := timestamppb.New(time.Now().Add(time.Hour))
	out, err := client.IssueCredential(ctx, &accessv1.IssueCredentialRequest{RequestId: name, Principal: p, Label: name, ExpiresAt: at})
	check(t, err)
	meta := out.GetReceipt().GetEvent().GetResult().GetCredential()
	if out.GetBearer() == "" || meta.GetId() == "" || meta.GetLabel() != name || !proto.Equal(meta.GetExpiresAt(), at) || meta.GetIssuedAt() == nil {
		t.Fatal("original issuance response lacks its bearer or exact metadata")
	}
	return out
}

func userKey(id string) *accessv1.PrincipalKey {
	return &accessv1.PrincipalKey{Kind: accessv1.PrincipalKind_PRINCIPAL_KIND_USER, SubjectId: id}
}

func openStore(t *testing.T, ctx context.Context, path string) *access.Store {
	t.Helper()
	s, err := accessstorage.OpenSQLite(ctx, path)
	check(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func bootstrap(t *testing.T, ctx context.Context, s *access.Store) string {
	t.Helper()
	intent := access.BootstrapIntent{AuthorityID: s.AuthorityID(), RequestID: "bootstrap", CredentialID: "bootstrap-credential",
		Principal: identity.Principal{Kind: identity.User, SubjectID: "first-admin"}}
	bearer := access.GenerateBearer()
	staged := access.BootstrapStageReceipt{Intent: intent, BearerDigest: sha256.Sum256([]byte(bearer))}
	out, err := s.Bootstrap(ctx, intent, staged, bearer)
	check(t, err)
	if out.State != access.BootstrapCommitted {
		t.Fatal("test bootstrap did not commit")
	}
	return bearer
}

func testTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	check(t, err)
	now := time.Now()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"access.test"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), BasicConstraintsValid: true, IsCA: true,
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, public, private)
	check(t, err)
	root, err := x509.ParseCertificate(der)
	check(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(root)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: private}}},
		&tls.Config{RootCAs: roots, ServerName: "access.test"}
}

func serve(t *testing.T, s *access.Store, tlsConfig *tls.Config) (string, func()) {
	t.Helper()
	server, err := grpctransport.NewAccessServer(s, tlsConfig)
	check(t, err)
	lis, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	closed := make(chan error, 1)
	go func() { closed <- server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		if err := <-closed; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve: %v", err)
		}
	})
	return lis.Addr().String(), server.GracefulStop
}

func checkMalformedManagement(t *testing.T, manage accessv1.AccessManagementServiceClient, ctx context.Context, principal *accessv1.PrincipalKey, code codes.Code) {
	t.Helper()
	_, err := manage.SetAdmin(ctx, &accessv1.SetAdminRequest{RequestId: "missing-admin-bool", Principal: principal})
	wantStatus(t, err, code, "")
	_, err = manage.IssueCredential(ctx, &accessv1.IssueCredentialRequest{
		RequestId: "invalid-expiry", Principal: principal, Label: "invalid expiry", ExpiresAt: &timestamppb.Timestamp{Nanos: 1_000_000_000},
	})
	wantStatus(t, err, code, "")
	_, err = manage.GetManagementReceipt(ctx, &accessv1.GetManagementReceiptRequest{Key: &accessv1.ManagementReceiptKey{
		RequestId: "wrong-target-kind", Operation: accessv1.ManagementOperation_MANAGEMENT_OPERATION_ISSUE_CREDENTIAL,
		Target: &accessv1.ManagementTarget{Target: &accessv1.ManagementTarget_Namespace{Namespace: "red"}},
	}})
	wantStatus(t, err, code, "")
}

func dial(t *testing.T, addr string, cred credentials.TransportCredentials, options ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	c, err := grpc.NewClient(addr, append([]grpc.DialOption{grpc.WithTransportCredentials(cred), grpc.WithNoProxy()}, options...)...)
	check(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func outgoing(ctx context.Context, authority, bearer string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, grpctransport.AuthorityIDHeader, authority, "authorization", "Bearer "+bearer)
}

func wantStatus(t *testing.T, err error, code codes.Code, reason string, secrets ...string) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("gRPC code = %v, want %v", status.Code(err), code)
	}
	for _, secret := range secrets {
		if strings.Contains(err.Error(), secret) {
			t.Fatal("gRPC error disclosed a credential, pin, or database path")
		}
	}
	if reason == "" {
		return
	}
	details := status.Convert(err).Details()
	if len(details) != 1 {
		t.Fatal("gRPC error lacks the typed reason")
	}
	info, ok := details[0].(*errdetails.ErrorInfo)
	if !ok || info.GetReason() != reason || info.GetDomain() != "access.v1" || len(info.GetMetadata()) != 0 {
		t.Fatalf("gRPC error does not carry safe reason %s", reason)
	}
}

func rejectSecrets(t *testing.T, md metadata.MD, secrets []string) {
	t.Helper()
	for _, v := range md {
		for _, value := range v {
			for _, secret := range secrets {
				if strings.Contains(value, secret) {
					t.Fatal("gRPC trailer disclosed a credential or authority pin")
				}
			}
		}
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
