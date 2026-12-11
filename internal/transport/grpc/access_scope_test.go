package grpctransport_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc/codes"
)

func TestAccessScopeUsesCurrentRoleEvenWithEarlierOperatorContext(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := openStore(t, ctx, filepath.Join(t.TempDir(), "access.sqlite"))
	admin := bootstrap(t, ctx, store)
	actor := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	_, err := store.CreatePrincipal(ctx, admin, "user", actor.Principal)
	check(t, err)
	_, err = store.CreateNamespace(ctx, admin, "ns", actor.Namespace)
	check(t, err)
	_, err = store.SetAssignment(ctx, admin, "operator", actor.Principal, actor.Namespace, access.Operator)
	check(t, err)
	credential, err := store.IssueCredential(ctx, admin, "credential", actor.Principal, func() (access.CredentialSpec, error) {
		return access.CredentialSpec{Label: "owner"}, nil
	})
	check(t, err)
	serverTLS, _, enrolled, _ := decisionPeerTLS(t)
	receiver, err := grpctransport.NewSelectedGatewayAdmissionServer(store, serverTLS, enrolled.Certificates[0].Leaf)
	check(t, err)
	remote, err := grpctransport.NewGatewayAdmissionClient(serveDecision(t, receiver), store.AuthorityID(), enrolled)
	check(t, err)
	t.Cleanup(func() { check(t, remote.Close()) })

	for _, test := range []struct {
		name   string
		source grpctransport.ScopeSource
	}{{"joined", store}, {"split", remote}} {
		t.Run(test.name, func(t *testing.T) {
			authority := store.AuthorityID()
			admit := func(ctx context.Context) (access.Admission, error) {
				return grpctransport.DecideScope(ctx, test.source, authority, credential.Bearer, actor.Namespace)
			}
			operator, err := admit(ctx)
			check(t, err)
			previous := grpctransport.WithDecision(ctx, operator)
			if !rpcauth.IsOperator(previous, actor) {
				t.Fatal("operator decision did not authorize the selected actor")
			}
			_, err = store.SetAssignment(ctx, admin, "member-"+test.name, actor.Principal, actor.Namespace, access.Member)
			check(t, err)
			member, err := admit(previous)
			check(t, err)
			current := grpctransport.WithDecision(previous, member)
			if verified, err := rpcauth.Actor(current); err != nil || verified != actor || rpcauth.IsOperator(current, actor) {
				t.Fatalf("current member decision left operator access: actor=%+v, err=%v", verified, err)
			}
			_, err = store.RemoveAssignment(ctx, admin, "remove-"+test.name, actor.Principal, actor.Namespace)
			check(t, err)
			_, err = admit(current)
			wantStatus(t, err, codes.PermissionDenied, "")
			_, err = store.SetAssignment(ctx, admin, "restore-"+test.name, actor.Principal, actor.Namespace, access.Operator)
			check(t, err)
		})
	}
}
