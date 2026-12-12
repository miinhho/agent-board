package grpctransport_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	decision "github.com/miinhho/agent-board/internal/transport/grpc/wire/decisionv1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func TestWorkspaceRegisteredRuntimeAdmission(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := openStore(t, ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	admin := bootstrap(t, ctx, store)
	owner := identity.Principal{Kind: identity.User, SubjectID: "owner"}
	workload := identity.Principal{Kind: identity.Workload, SubjectID: "runtime"}
	otherWorkload := identity.Principal{Kind: identity.Workload, SubjectID: "unrelated"}
	for _, p := range []identity.Principal{owner, workload, otherWorkload} {
		_, err := store.CreatePrincipal(ctx, admin, "create-"+p.SubjectID, p)
		check(t, err)
	}
	for _, ns := range []string{"red", "owner-only", "workload-only"} {
		_, err := store.CreateNamespace(ctx, admin, "create-"+ns, ns)
		check(t, err)
		for _, p := range []identity.Principal{owner, workload, otherWorkload} {
			if (ns == "owner-only" && p != owner) || (ns == "workload-only" && p == owner) {
				continue
			}
			_, err = store.SetAssignment(ctx, admin, "assign-"+ns+"-"+p.SubjectID, p, ns, access.Member)
			check(t, err)
		}
	}
	issue := func(p identity.Principal, label string) access.Issuance {
		t.Helper()
		out, err := store.IssueCredential(ctx, admin, "issue-"+label, p, func() (access.CredentialSpec, error) {
			return access.CredentialSpec{Label: label}, nil
		})
		check(t, err)
		return out
	}
	first, second := issue(owner, "first"), issue(owner, "second")
	firstID, secondID := first.Receipt.Event.Result.Credential.ID, second.Receipt.Event.Result.Credential.ID
	bearer, otherBearer := issue(workload, "runtime").Bearer, issue(otherWorkload, "unrelated").Bearer
	authority := store.AuthorityID()
	request := access.RegisteredRuntimeAdmission{
		AuthorityID: authority, Namespace: "red", OwnerID: owner.SubjectID, CredentialID: firstID, WorkloadID: workload.SubjectID,
	}

	serverTLS, ordinary, enrolled, other := decisionPeerTLS(t)
	workspace, err := grpctransport.NewWorkspaceAdmissionServer(store, serverTLS, enrolled.Certificates[0].Leaf)
	check(t, err)
	privateAddress := serveDecision(t, workspace)
	client, err := grpctransport.NewWorkspaceAdmissionClient(privateAddress, authority, enrolled)
	check(t, err)
	t.Cleanup(func() { _ = client.Close() })

	deny := func(source access.RegisteredRuntimeSource, token string, input access.RegisteredRuntimeAdmission, want error) {
		t.Helper()
		if err := source.AdmitRegisteredRuntime(ctx, token, input); !errors.Is(err, want) {
			t.Fatalf("runtime admission error = %v, want %v", err, want)
		}
	}
	for _, source := range []access.RegisteredRuntimeSource{store, client} {
		check(t, source.AdmitRegisteredRuntime(ctx, bearer, request))
		deny(source, otherBearer, request, access.ErrPermissionDenied)
		deny(source, first.Bearer, request, access.ErrPermissionDenied)
		wrong := request
		wrong.AuthorityID = "different-authority"
		deny(source, bearer, wrong, access.ErrAuthorityMismatch)
		for _, ns := range []string{"owner-only", "workload-only"} {
			wrong = request
			wrong.Namespace = ns
			deny(source, bearer, wrong, access.ErrPermissionDenied)
		}
	}
	_, err = client.AdmitExecutionPair(ctx, bearer, request.Namespace, request.OwnerID, request.WorkloadID)
	check(t, err)
	_, err = client.Admit(ctx, bearer, request.Namespace)
	check(t, err)

	wireRequest := &decision.AdmitRegisteredRuntimeRequest{
		Namespace: request.Namespace, OwnerId: request.OwnerID, CredentialId: firstID, ExpectedWorkloadId: request.WorkloadID,
	}
	privateConn := dial(t, privateAddress, credentials.NewTLS(enrolled))
	private := decision.NewWorkspaceAdmissionClient(privateConn)
	_, err = private.AdmitRegisteredRuntime(outgoing(ctx, "different-authority", bearer), wireRequest)
	wantStatus(t, err, codes.Unavailable, "AUTHORITY_MISMATCH")
	wrongPeer := decision.NewWorkspaceAdmissionClient(dial(t, privateAddress, credentials.NewTLS(other)))
	_, err = wrongPeer.AdmitRegisteredRuntime(outgoing(ctx, authority, bearer), wireRequest)
	wantStatus(t, err, codes.Unavailable, "")
	_, err = decision.NewGatewayPushDecisionClient(privateConn).CheckPushCredential(
		metadata.AppendToOutgoingContext(ctx, grpctransport.AuthorityIDHeader, authority),
		&decision.CheckPushCredentialRequest{Namespace: request.Namespace, PrincipalKind: string(owner.Kind), SubjectId: owner.SubjectID, CredentialId: firstID},
	)
	wantStatus(t, err, codes.Unimplemented, "")
	publicAddress, _ := serve(t, store, serverTLS)
	public := decision.NewWorkspaceAdmissionClient(dial(t, publicAddress, credentials.NewTLS(ordinary)))
	_, err = public.AdmitRegisteredRuntime(outgoing(ctx, authority, bearer), wireRequest)
	wantStatus(t, err, codes.Unimplemented, "")
	execution, err := grpctransport.NewExecutionAdmissionServer(store, serverTLS, enrolled.Certificates[0].Leaf)
	check(t, err)
	executionConn := dial(t, serveDecision(t, execution), credentials.NewTLS(enrolled))
	_, err = decision.NewWorkspaceAdmissionClient(executionConn).AdmitRegisteredRuntime(outgoing(ctx, authority, bearer), wireRequest)
	wantStatus(t, err, codes.Unimplemented, "")

	_, err = store.RevokeCredential(ctx, admin, "revoke-first", owner, firstID)
	check(t, err)
	_, err = store.Admit(ctx, second.Bearer, request.Namespace)
	check(t, err)
	for _, source := range []access.RegisteredRuntimeSource{store, client} {
		deny(source, bearer, request, access.ErrPermissionDenied)
		stillActive := request
		stillActive.CredentialID = secondID
		check(t, source.AdmitRegisteredRuntime(ctx, bearer, stillActive))
	}
}
