package app

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func TestInboxRegistrationUsesLiveAccessAuthority(t *testing.T) {
	for _, split := range []bool{false, true} {
		mode := "joined"
		if split {
			mode = "split"
		}
		t.Run(mode, func(t *testing.T) { testInboxLiveAuthority(t, split) })
	}
}

func testInboxLiveAuthority(t *testing.T, split bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	dir := t.TempDir()
	authority, err := access.OpenSQLite(ctx, filepath.Join(dir, "access.sqlite"))
	mustWork(t, err)
	closeAuthority := sync.OnceFunc(func() { mustWork(t, authority.Close()) })
	t.Cleanup(closeAuthority)
	admin := bootstrapInboxAuthority(t, authority)
	for _, namespace := range []string{"red", "blue", "empty"} {
		_, err = authority.CreateNamespace(ctx, admin, "namespace-"+namespace, namespace)
		mustWork(t, err)
	}
	operator := addInboxAuthorityPrincipal(t, authority, admin, "operator", identity.User, "red", access.Operator)
	_, err = authority.SetAssignment(ctx, admin, "operator-empty", operator, "empty", access.Operator)
	mustWork(t, err)
	member := addInboxAuthorityPrincipal(t, authority, admin, "publisher", identity.User, "red", access.Member)
	first := addInboxAuthorityPrincipal(t, authority, admin, "worker-a", identity.Workload, "red", access.Member)
	disabled := addInboxAuthorityPrincipal(t, authority, admin, "worker-b-disabled", identity.Workload, "red", access.Member)
	outside := addInboxAuthorityPrincipal(t, authority, admin, "worker-c-outside", identity.Workload, "blue", access.Member)
	second := addInboxAuthorityPrincipal(t, authority, admin, "worker-z", identity.Workload, "red", access.Operator)
	_, err = authority.DisablePrincipal(ctx, admin, "disable-workload", disabled)
	mustWork(t, err)
	issue := func(p identity.Principal, name string) access.Issuance {
		t.Helper()
		out, err := authority.IssueCredential(ctx, admin, name, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: name}, nil
		})
		mustWork(t, err)
		return out
	}
	operatorToken := issue(operator, "operator-access-only").Bearer
	stale := issue(operator, "operator-also-legacy")
	memberToken := issue(member, "ordinary-publisher").Bearer
	workloadToken := issue(second, "workload-also-operator").Bearer

	tlsFixture := inboxAuthorityTLS(t, dir)
	var decisions inboxAuthority = authority
	unavailable := closeAuthority
	if split {
		receiver, err := accessrpc.NewInboxAdmissionServer(authority, tlsFixture.accessServer, tlsFixture.enrolled.Leaf)
		mustWork(t, err)
		addr, stop := serveInboxGRPC(t, receiver)
		unavailable = stop
		privateConfig := &tls.Config{RootCAs: tlsFixture.roots, ServerName: "access.test", Certificates: []tls.Certificate{tlsFixture.enrolled}}
		private, err := accessrpc.NewInboxAdmissionClient(addr, authority.AuthorityID(), privateConfig)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, private.Close()) })
		decisions = private
		_, err = private.ListInboxWorkloads(ctx, access.GenerateBearer(), "red", access.PageRequest[string]{})
		assertInboxCode(t, err, codes.Unauthenticated)
		wrongConfig := privateConfig.Clone()
		wrongConfig.Certificates = []tls.Certificate{tlsFixture.unenrolled}
		wrongPeer, err := accessrpc.NewInboxAdmissionClient(addr, authority.AuthorityID(), wrongConfig)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, wrongPeer.Close()) })
		_, err = wrongPeer.AdmitInboxRegistration(ctx, operatorToken, "red", first.SubjectID)
		assertInboxCode(t, err, codes.Unavailable)
		wrongAuthority, err := accessrpc.NewInboxAdmissionClient(addr, "wrong-authority", privateConfig)
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, wrongAuthority.Close()) })
		_, err = wrongAuthority.ListInboxWorkloads(ctx, operatorToken, "red", access.PageRequest[string]{})
		assertInboxCode(t, err, codes.Unavailable)
	}

	// The shadow operator and targets are intentionally allowed by the old policy.
	// A selected authority must never fall back to that policy on denial or outage.
	shadow := identity.Principal{Kind: identity.User, SubjectID: "legacy-observer"}
	policy, err := identity.NewNamespaces(map[string]identity.Membership{"red": {
		Members:   []identity.Principal{shadow, member, first, second, disabled, outside},
		Operators: []identity.Principal{shadow},
	}})
	mustWork(t, err)
	observer := access.GenerateBearer()
	static, err := auth.NewCredentials([]auth.Credential{
		{Token: observer, Principal: shadow}, {Token: stale.Bearer, Principal: shadow}, {Token: memberToken, Principal: member},
	})
	mustWork(t, err)
	store, err := inbox.OpenSQLite(ctx, filepath.Join(dir, "inbox.sqlite"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	svc, err := inbox.NewService(store, time.Minute, policy)
	mustWork(t, err)
	var lost atomic.Bool
	endpoint := func(source inboxAuthority) inboxv1.InboxServiceClient {
		t.Helper()
		server := grpc.NewServer(grpc.Creds(credentials.NewTLS(tlsFixture.inboxServer)), grpc.ChainUnaryInterceptor(
			inboxAdmissionUnary(static.Unary()), inboxAdmissionUnary(namespaceUnary(policy)),
			func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				res, err := next(ctx, req)
				if r, ok := req.(*inboxv1.RegisterSubscriptionRequest); ok && err == nil && r.GetSubscriptionId() == "saved" && lost.CompareAndSwap(false, true) {
					return nil, status.Error(codes.Unavailable, "fixture dropped the committed response")
				}
				return res, err
			},
		))
		inboxv1.RegisterInboxServiceServer(server, &inboxRPC{svc: svc, admission: source})
		addr, _ := serveInboxGRPC(t, server)
		conn, err := grpc.NewClient(addr, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: tlsFixture.roots, ServerName: "inbox.test",
		})))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, conn.Close()) })
		return inboxv1.NewInboxServiceClient(conn)
	}
	client := endpoint(decisions)
	legacy := endpoint(nil)
	listReq := &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "red", PageSize: 1}
	_, err = legacy.ListSubscriptionWorkloads(outgoingCredential(ctx, observer), listReq)
	assertInboxCode(t, err, codes.Unimplemented)
	visible, err := client.ListSubscriptionWorkloads(outgoingCredential(ctx, operatorToken), listReq)
	mustWork(t, err)
	if !slices.Equal(visible.GetWorkloadIds(), []string{first.SubjectID}) || visible.GetNextPageToken() == "" {
		t.Fatalf("wrong first workload page: %v", visible)
	}
	token := visible.GetNextPageToken()
	visible, err = client.ListSubscriptionWorkloads(outgoingCredential(ctx, stale.Bearer), &inboxv1.ListSubscriptionWorkloadsRequest{
		Namespace: "red", PageSize: 1, PageToken: token,
	})
	mustWork(t, err)
	if !slices.Equal(visible.GetWorkloadIds(), []string{second.SubjectID}) || visible.GetNextPageToken() != "" {
		t.Fatalf("wrong second workload page: %v", visible)
	}
	empty, err := client.ListSubscriptionWorkloads(outgoingCredential(ctx, operatorToken), &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "empty"})
	mustWork(t, err)
	if len(empty.GetWorkloadIds()) != 0 || empty.GetNextPageToken() != "" {
		t.Fatalf("authorized empty returned workload metadata: %v", empty)
	}
	_, err = client.ListSubscriptionWorkloads(outgoingCredential(ctx, operatorToken), &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "empty", PageToken: token})
	assertInboxCode(t, err, codes.InvalidArgument)
	for _, denied := range []struct {
		bearer string
		code   codes.Code
	}{{admin, codes.PermissionDenied}, {memberToken, codes.PermissionDenied}, {workloadToken, codes.PermissionDenied}, {access.GenerateBearer(), codes.Unauthenticated}} {
		page, err := client.ListSubscriptionWorkloads(outgoingCredential(ctx, denied.bearer), &inboxv1.ListSubscriptionWorkloadsRequest{
			Namespace: "red", PageToken: "malformed",
		})
		assertInboxCode(t, err, denied.code)
		if page != nil {
			t.Fatalf("denied list reached workload metadata: %v", page)
		}
	}

	register := func(bearer, subscription, id, topic string, code codes.Code) {
		t.Helper()
		reply, err := client.RegisterSubscription(outgoingCredential(ctx, bearer), &inboxv1.RegisterSubscriptionRequest{
			Namespace: "red", Topic: topic, SubscriptionId: subscription, WorkloadId: id,
		})
		assertInboxCode(t, err, code)
		if code == codes.OK {
			if reply.GetReceipt().GetSubscriptionId() != subscription {
				t.Fatalf("wrong registration receipt: %v", reply)
			}
		} else if reply != nil {
			t.Fatalf("failed registration returned a receipt: %v", reply)
		}
	}
	assertStored := func(want ...string) {
		t.Helper()
		list, err := client.ListSubscriptions(outgoingCredential(ctx, observer), &inboxv1.ListSubscriptionsRequest{Namespace: "red"})
		mustWork(t, err)
		var ids []string
		for _, sub := range list.GetSubscriptions() {
			ids = append(ids, sub.GetSubscriptionId())
			if sub.GetSubscriptionId() == "saved" && (sub.GetTopic() != "jobs" || sub.GetWorkloadId() != second.SubjectID) {
				t.Fatalf("saved subscription changed: %v", sub)
			}
		}
		if !slices.Equal(ids, want) {
			t.Fatalf("stored subscriptions = %v, want %v", ids, want)
		}
	}
	_, err = authority.RemoveAssignment(ctx, admin, "revoke-after-list", first, "red")
	mustWork(t, err)
	register(stale.Bearer, "revoked-target", first.SubjectID, "jobs", codes.PermissionDenied)
	register(stale.Bearer, "disabled-target", disabled.SubjectID, "jobs", codes.PermissionDenied)
	register(stale.Bearer, "foreign-target", outside.SubjectID, "jobs", codes.PermissionDenied)
	assertStored()

	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.Unavailable)
	assertStored("saved")
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.OK)
	_, err = authority.RemoveAssignment(ctx, admin, "revoke-before-replay", second, "red")
	mustWork(t, err)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.PermissionDenied)
	assertStored("saved")
	_, err = authority.SetAssignment(ctx, admin, "restore-before-replay", second, "red", access.Member)
	mustWork(t, err)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.OK)
	register(stale.Bearer, "saved", second.SubjectID, "changed-topic", codes.AlreadyExists)

	_, err = client.Publish(outgoingCredential(ctx, memberToken), &inboxv1.PublishRequest{Namespace: "red", Topic: "jobs", MessageId: "ordinary-publication"})
	mustWork(t, err)
	_, err = authority.RevokeCredential(ctx, admin, "revoke-stale-bearer", operator, stale.Receipt.Event.Result.Credential.ID)
	mustWork(t, err)
	_, err = client.ListSubscriptionWorkloads(outgoingCredential(ctx, stale.Bearer), listReq)
	assertInboxCode(t, err, codes.Unauthenticated)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.Unauthenticated)
	register(stale.Bearer, "revoked-bearer", second.SubjectID, "jobs", codes.Unauthenticated)
	unavailable()
	_, err = client.ListSubscriptionWorkloads(outgoingCredential(ctx, operatorToken), &inboxv1.ListSubscriptionWorkloadsRequest{Namespace: "empty"})
	assertInboxCode(t, err, codes.Unavailable)
	register(stale.Bearer, "outage", second.SubjectID, "jobs", codes.Unavailable)
	register(stale.Bearer, "saved", second.SubjectID, "jobs", codes.Unavailable)
	assertStored("saved")
}

func bootstrapInboxAuthority(t *testing.T, store *access.Store) string {
	t.Helper()
	bearer := access.GenerateBearer()
	intent := access.BootstrapIntent{AuthorityID: store.AuthorityID(), RequestID: "bootstrap", CredentialID: "bootstrap-token",
		Principal: identity.Principal{Kind: identity.User, SubjectID: "admin"}}
	out, err := store.Bootstrap(t.Context(), intent, access.BootstrapStageReceipt{Intent: intent, BearerDigest: sha256.Sum256([]byte(bearer))}, bearer)
	mustWork(t, err)
	if out.State != access.BootstrapCommitted {
		t.Fatal("fixture credential did not commit")
	}
	return bearer
}

func addInboxAuthorityPrincipal(t *testing.T, store *access.Store, admin, id string, kind identity.Kind, namespace string, role access.Role) identity.Principal {
	t.Helper()
	p := identity.Principal{Kind: kind, SubjectID: id}
	_, err := store.CreatePrincipal(t.Context(), admin, "principal-"+id, p)
	mustWork(t, err)
	_, err = store.SetAssignment(t.Context(), admin, "assignment-"+id, p, namespace, role)
	mustWork(t, err)
	return p
}

func assertInboxCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("got %v, want %v: %v", got, want, err)
	}
}

type inboxGRPCReceiver interface {
	Serve(net.Listener) error
	Stop()
}

func serveInboxGRPC(t *testing.T, receiver inboxGRPCReceiver) (string, func()) {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp4", "127.0.0.1:0")
	mustWork(t, err)
	served := make(chan error, 1)
	go func() { served <- receiver.Serve(listener) }()
	stop := sync.OnceFunc(func() {
		receiver.Stop()
		mustWork(t, <-served)
	})
	t.Cleanup(stop)
	return listener.Addr().String(), stop
}

type inboxTLSFixture struct {
	roots                     *x509.CertPool
	accessServer, inboxServer *tls.Config
	enrolled, unenrolled      tls.Certificate
}

func inboxAuthorityTLS(t *testing.T, dir string) inboxTLSFixture {
	t.Helper()
	ca, signer := writeTestTLSIssuer(t, dir, "inbox-authority")
	pem, err := os.ReadFile(filepath.Join(dir, "inbox-authority-ca.pem"))
	mustWork(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		t.Fatal("fixture root certificate failed to load")
	}
	server := func(name string) *tls.Config {
		t.Helper()
		writeSplitTLSLeaf(t, dir, name, name+".test", ca, signer)
		cert, err := tls.LoadX509KeyPair(filepath.Join(dir, name+"-leaf.pem"), filepath.Join(dir, name+"-key.pem"))
		mustWork(t, err)
		return &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: roots}
	}
	client := func() tls.Certificate {
		t.Helper()
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		mustWork(t, err)
		leaf := &x509.Certificate{NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, signer)
		mustWork(t, err)
		leaf, err = x509.ParseCertificate(der)
		mustWork(t, err)
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
	}
	return inboxTLSFixture{roots: roots, accessServer: server("access"), inboxServer: server("inbox"), enrolled: client(), unenrolled: client()}
}
