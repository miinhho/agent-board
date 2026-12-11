package grpctransport_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"path/filepath"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	decision "github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	wire "github.com/miinhho/agent-board/internal/transport/grpc/wire/executiondecisionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestExecutionAdmissionTLSUsesExactLivePair(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	s := openStore(t, ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	admin := bootstrap(t, ctx, s)
	authority := s.AuthorityID()
	ownerA := identity.Principal{Kind: identity.User, SubjectID: "runner-a"}
	ownerB := identity.Principal{Kind: identity.User, SubjectID: "owner-b"}
	workerA := identity.Principal{Kind: identity.Workload, SubjectID: "runner-a"}
	workerB := identity.Principal{Kind: identity.Workload, SubjectID: "runner-b"}
	for _, ns := range []string{"red", "blue"} {
		_, err := s.CreateNamespace(ctx, admin, "create-"+ns, ns)
		check(t, err)
	}
	for _, p := range []identity.Principal{ownerA, ownerB, workerA, workerB} {
		key := string(p.Kind) + "-" + p.SubjectID
		_, err := s.CreatePrincipal(ctx, admin, "create-"+key, p)
		check(t, err)
		_, err = s.SetAssignment(ctx, admin, "red-"+key, p, "red", access.Member)
		check(t, err)
		if p == ownerA || p == workerB {
			_, err = s.SetAssignment(ctx, admin, "blue-"+key, p, "blue", access.Operator)
			check(t, err)
		}
	}
	issue := func(p identity.Principal) access.Issuance {
		out, err := s.IssueCredential(ctx, admin, "issue-"+string(p.Kind)+"-"+p.SubjectID, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: "pair-test"}, nil
		})
		check(t, err)
		return out
	}
	credA, credB := issue(workerA), issue(workerB)
	userA := issue(ownerA)
	serverTLS, ordinary, enrolled, other := decisionPeerTLS(t)
	receiver, err := grpctransport.NewExecutionAdmissionServer(s, serverTLS, enrolled.Certificates[0].Leaf)
	check(t, err)
	address := serveDecision(t, receiver)
	conn := dial(t, address, credentials.NewTLS(enrolled))
	client := wire.NewExecutionAdmissionClient(conn)
	req := func(ns string, owner, worker identity.Principal) *decision.AdmitPairRequest {
		return &decision.AdmitPairRequest{Namespace: ns, OwnerId: owner.SubjectID, ExpectedWorkloadId: worker.SubjectID}
	}
	allow := func(bearer, ns string, owner, worker identity.Principal) {
		t.Helper()
		out, err := client.AdmitPair(outgoing(ctx, authority, bearer), req(ns, owner, worker))
		check(t, err)
		want := &decision.AdmitPairResponse{AuthorityId: authority, Namespace: ns, OwnerId: owner.SubjectID, WorkloadId: worker.SubjectID}
		if !proto.Equal(out, want) {
			t.Fatalf("decision = %v, want %v", out, want)
		}
	}
	deny := func(call context.Context, in *decision.AdmitPairRequest, code codes.Code, reason string) {
		t.Helper()
		out, err := client.AdmitPair(call, in)
		wantStatus(t, err, code, reason, admin, credA.Bearer, credB.Bearer)
		if out != nil {
			t.Fatal("refusal returned a partial decision")
		}
	}

	scope := &decision.AdmitRequest{Namespace: "blue"}
	admission, err := client.Admit(outgoing(ctx, authority, userA.Bearer), scope)
	check(t, err)
	if admission.GetAuthorityId() != authority || admission.GetNamespace() != "blue" ||
		admission.GetSubjectId() != ownerA.SubjectID || admission.GetPrincipalKind() != string(ownerA.Kind) ||
		admission.GetRole() != decision.NamespaceRole_NAMESPACE_ROLE_OPERATOR {
		t.Fatalf("unexpected scoped decision: %v", admission)
	}
	allow(credA.Bearer, "red", ownerA, workerA)
	allow(credB.Bearer, "red", ownerB, workerB)
	allow(credB.Bearer, "blue", ownerA, workerB)
	redA := req("red", ownerA, workerA)
	deny(outgoing(ctx, authority, credB.Bearer), redA, codes.PermissionDenied, "")
	deny(outgoing(ctx, authority, userA.Bearer), redA, codes.PermissionDenied, "")
	deny(outgoing(ctx, authority, credA.Bearer), req("blue", ownerA, workerA), codes.PermissionDenied, "")
	deny(outgoing(ctx, authority, credB.Bearer), req("blue", ownerB, workerB), codes.PermissionDenied, "")
	deny(outgoing(ctx, authority, credB.Bearer), req("red", workerB, workerB), codes.PermissionDenied, "")
	deny(outgoing(ctx, authority, credA.Bearer), req("red", ownerA, identity.Principal{}), codes.InvalidArgument, "")
	deny(outgoing(ctx, authority, "not-a-bearer"), redA, codes.Unauthenticated, "")
	deny(metadata.AppendToOutgoingContext(ctx, grpctransport.AuthorityIDHeader, authority), redA, codes.Unauthenticated, "")
	deny(outgoing(ctx, "different-authority", credA.Bearer), redA, codes.Unavailable, "AUTHORITY_MISMATCH")
	deny(metadata.AppendToOutgoingContext(outgoing(ctx, authority, credA.Bearer), grpctransport.AuthorityIDHeader, authority), redA, codes.Unavailable, "AUTHORITY_MISMATCH")

	publicAddr, _ := serve(t, s, serverTLS)
	publicPair := wire.NewExecutionAdmissionClient(dial(t, publicAddr, credentials.NewTLS(ordinary)))
	_, err = publicPair.AdmitPair(outgoing(ctx, authority, credA.Bearer), redA)
	wantStatus(t, err, codes.Unimplemented, "")
	_, err = publicPair.Admit(outgoing(ctx, authority, userA.Bearer), scope)
	wantStatus(t, err, codes.Unimplemented, "")
	_, err = accessv1.NewAccessServiceClient(conn).GetCaller(outgoing(ctx, authority, admin), &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unimplemented, "")

	_, err = s.RemoveAssignment(ctx, admin, "remove-blue-owner", ownerA, "blue")
	check(t, err)
	_, err = client.Admit(outgoing(ctx, authority, userA.Bearer), scope)
	wantStatus(t, err, codes.PermissionDenied, "")
	deny(outgoing(ctx, authority, credB.Bearer), req("blue", ownerA, workerB), codes.PermissionDenied, "")
	_, err = s.RemoveAssignment(ctx, admin, "remove-red-workload", workerA, "red")
	check(t, err)
	deny(outgoing(ctx, authority, credA.Bearer), redA, codes.PermissionDenied, "")
	_, err = s.SetAssignment(ctx, admin, "restore-red-workload", workerA, "red", access.Member)
	check(t, err)
	_, err = s.DisablePrincipal(ctx, admin, "disable-owner", ownerA)
	check(t, err)
	deny(outgoing(ctx, authority, credA.Bearer), redA, codes.PermissionDenied, "")
	_, err = s.RevokeCredential(ctx, admin, "revoke-workload", workerA, credA.Receipt.Event.Result.Credential.ID)
	check(t, err)
	deny(outgoing(ctx, authority, credA.Bearer), req("red", ownerB, workerA), codes.Unauthenticated, "")
	allow(credB.Bearer, "red", ownerB, workerB)

	check(t, s.Close())
	_, err = client.AdmitPair(outgoing(ctx, authority, credB.Bearer), req("red", ownerB, workerB))
	wantStatus(t, err, codes.Unavailable, "", credB.Bearer)
	if status.Convert(err).Message() != "access authority unavailable" {
		t.Fatalf("enrolled caller did not reach the unavailable authority: %v", err)
	}
	// TLS 1.2 guarantees the peer sees the server's authentication result
	// before Handshake returns; a gRPC Unavailable alone cannot prove this.
	for name, config := range map[string]*tls.Config{"no-client-cert": ordinary, "other-role": other, "enrolled": enrolled} {
		t.Run(name, func(t *testing.T) {
			peerConfig := config.Clone()
			peerConfig.MaxVersion = tls.VersionTLS12
			peerConfig.NextProtos = []string{"h2"}
			socket, err := (&tls.Dialer{Config: peerConfig}).DialContext(ctx, "tcp", address)
			if name == "enrolled" {
				check(t, err)
				check(t, socket.Close())
				return
			}
			if err == nil {
				_ = socket.Close()
				t.Fatal("unenrolled client completed mutual TLS")
			}
			var alert tls.AlertError
			if !errors.As(err, &alert) {
				// TCP TLS alerts are surfaced as a remote error, unlike QUIC.
				var op *net.OpError
				if !errors.As(err, &op) || op.Op != "remote error" {
					t.Fatalf("expected remote TLS alert, got %v", err)
				}
			}
		})
	}
}

func serveDecision(t *testing.T, r *grpctransport.AccessReceiver) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	check(t, err)
	result := make(chan error, 1)
	go func() { result <- r.Serve(listener) }()
	t.Cleanup(func() {
		r.Stop()
		if err := <-result; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("decision listener: %v", err)
		}
	})
	return listener.Addr().String()
}

func decisionPeerTLS(t *testing.T) (server, ordinary, enrolled, other *tls.Config) {
	t.Helper()
	server, ordinary = testTLS(t)
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	check(t, err)
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	check(t, err)
	root, err := x509.ParseCertificate(der)
	check(t, err)
	server.ClientCAs = x509.NewCertPool()
	server.ClientCAs.AddCert(root)
	client := func(serial int64) *tls.Config {
		pub, private, err := ed25519.GenerateKey(rand.Reader)
		check(t, err)
		leaf := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter,
			KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
		encoded, err := x509.CreateCertificate(rand.Reader, leaf, root, pub, key)
		check(t, err)
		parsed, err := x509.ParseCertificate(encoded)
		check(t, err)
		_, err = parsed.Verify(x509.VerifyOptions{Roots: server.ClientCAs, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
		check(t, err)
		config := ordinary.Clone()
		config.Certificates = []tls.Certificate{{Certificate: [][]byte{encoded, der}, PrivateKey: private, Leaf: parsed}}
		return config
	}
	return server, ordinary, client(2), client(3)
}
