package grpctransport_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	decision "github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func TestGatewayPushDecisionRequiresEnrolledPeerAndCurrentExactCredential(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := openStore(t, ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	admin := bootstrap(t, ctx, store)
	authority := store.AuthorityID()
	owner := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "push-owner"}}
	_, err := store.CreatePrincipal(ctx, admin, "create-owner", owner.Principal)
	check(t, err)
	for _, ns := range []string{"red", "blue"} {
		_, err := store.CreateNamespace(ctx, admin, "create-"+ns, ns)
		check(t, err)
	}
	_, err = store.SetAssignment(ctx, admin, "assign-owner", owner.Principal, owner.Namespace, access.Member)
	check(t, err)
	issue := func(name string) access.Issuance {
		t.Helper()
		out, err := store.IssueCredential(ctx, admin, "issue-"+name, owner.Principal, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: name}, nil
		})
		check(t, err)
		return out
	}
	first, second := issue("first"), issue("second")
	firstID := first.Receipt.Event.Result.Credential.ID
	secondID := second.Receipt.Event.Result.Credential.ID
	serverTLS, ordinary, enrolled, other := decisionPeerTLS(t)
	receiver, err := grpctransport.NewSelectedGatewayAdmissionServer(store, serverTLS, enrolled.Certificates[0].Leaf, nil)
	check(t, err)
	privateAddress := serveDecision(t, receiver)
	publicAddress, _ := serve(t, store, serverTLS)
	client, err := grpctransport.NewGatewayAdmissionClient(privateAddress, authority, enrolled)
	check(t, err)
	t.Cleanup(func() { _ = client.Close() })

	// The same Access snapshot is evaluated in-process and over the private wire.
	check(t, store.CheckPushCredential(ctx, authority, owner, firstID))
	check(t, client.CheckPushCredential(ctx, authority, owner, firstID))
	wantStatus(t, client.CheckPushCredential(ctx, "different-authority", owner, firstID), codes.Unavailable, "AUTHORITY_MISMATCH")
	wrongNamespace := owner
	wrongNamespace.Namespace = "blue"
	wantStatus(t, client.CheckPushCredential(ctx, authority, wrongNamespace, firstID), codes.PermissionDenied, "")
	wrongKind := owner
	wrongKind.Kind = identity.Workload
	wantStatus(t, client.CheckPushCredential(ctx, authority, wrongKind, firstID), codes.PermissionDenied, "")

	call := metadata.AppendToOutgoingContext(ctx, grpctransport.AuthorityIDHeader, authority)
	wireConn := dial(t, privateAddress, credentials.NewTLS(enrolled))
	wire := decision.NewGatewayPushDecisionClient(wireConn)
	request := &decision.CheckPushCredentialRequest{Namespace: owner.Namespace, PrincipalKind: string(owner.Kind), SubjectId: owner.SubjectID, CredentialId: firstID}
	_, err = wire.CheckPushCredential(metadata.AppendToOutgoingContext(ctx, grpctransport.AuthorityIDHeader, "different-authority"), request)
	wantStatus(t, err, codes.Unavailable, "AUTHORITY_MISMATCH")
	_, err = wire.CheckPushCredential(outgoing(ctx, authority, first.Bearer), request)
	wantStatus(t, err, codes.Unauthenticated, "", first.Bearer)
	admission := decision.NewGatewayAdmissionClient(wireConn)
	_, err = admission.Admit(call, &decision.AdmitRequest{Namespace: owner.Namespace})
	wantStatus(t, err, codes.Unauthenticated, "")
	_, err = admission.GetCaller(call, &accessv1.GetCallerRequest{})
	wantStatus(t, err, codes.Unauthenticated, "")
	wrongPeer := decision.NewGatewayPushDecisionClient(dial(t, privateAddress, credentials.NewTLS(other)))
	_, err = wrongPeer.CheckPushCredential(call, request)
	wantStatus(t, err, codes.Unavailable, "")
	public := decision.NewGatewayPushDecisionClient(dial(t, publicAddress, credentials.NewTLS(ordinary)))
	_, err = public.CheckPushCredential(outgoing(ctx, authority, admin), request)
	wantStatus(t, err, codes.Unimplemented, "")

	_, err = store.RevokeCredential(ctx, admin, "revoke-first", owner.Principal, firstID)
	check(t, err)
	wantStatus(t, client.CheckPushCredential(ctx, authority, owner, firstID), codes.PermissionDenied, "")
	check(t, client.CheckPushCredential(ctx, authority, owner, secondID))
	_, err = store.RemoveAssignment(ctx, admin, "unassign-owner", owner.Principal, owner.Namespace)
	check(t, err)
	wantStatus(t, client.CheckPushCredential(ctx, authority, owner, secondID), codes.PermissionDenied, "")
	check(t, store.Close())
	wantStatus(t, client.CheckPushCredential(ctx, authority, owner, secondID), codes.Unavailable, "")
}
