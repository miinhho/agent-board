package integration

import (
	"context"
	"slices"
	"testing"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGetCallerOnInboxOnlyDeployment(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, f.dir)
	createInstalledNamespaces(t, ctx, store, admin, "red", "blue", "green")
	alice := addInstalledPrincipal(t, ctx, store, admin, "alice", identity.User, "red", access.Member)
	bob := addInstalledPrincipal(t, ctx, store, admin, "bob", identity.User, "blue", access.Member)
	worker := identity.Principal{Kind: identity.Workload, SubjectID: alice.SubjectID}
	_, err := store.CreatePrincipal(ctx, admin, "worker-alice", worker)
	mustWork(t, err)
	_, err = store.SetAssignment(ctx, admin, "worker-blue", worker, "blue", access.Member)
	mustWork(t, err)
	_, err = store.SetAssignment(ctx, admin, "alice-green", alice, "green", access.Member)
	mustWork(t, err)
	aliceToken := issueInstalledBearer(t, ctx, store, admin, "alice", alice)
	bobToken := issueInstalledBearer(t, ctx, store, admin, "bob", bob)
	workerToken := issueInstalledBearer(t, ctx, store, admin, "worker-alice", worker)
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	inboxRPC := f.listener("inbox")
	decision := f.peer("inbox-decision")
	accessDoc := installedAccessDocument(authority, f.listener("access"))
	accessDoc.Access["inbox_decision"] = decision.listenerFields()
	doc := newInstalledDocument(inboxRPC, installedFields{"authority_id": authority, "address": "tls://" + decision.server.GRPC,
		"ca": installedRootFile, "inbox_server_cert": decision.server.TLS.Cert, "clients": map[string]installedKeyPair{"inbox": decision.client}}, "inbox")
	doc.Inbox = installedFields{"database": installedDatabase("inbox")}
	accessPath, path := f.writeJSON("access.json", accessDoc), f.writeJSON("inbox.json", doc)
	f.start(ctx, accessPath)
	f.start(ctx, path)
	client := accessv1.NewAccessServiceClient(dialInstalledRPC(t, inboxRPC.GRPC, f.clientTLS()))
	for _, tc := range []struct {
		token string
		actor identity.Principal
		want  []string
	}{
		{aliceToken, alice, []string{"green", "red"}},
		{bobToken, bob, []string{"blue"}},
		{workerToken, worker, []string{"blue"}},
	} {
		got, err := client.GetCaller(rpcauth.Outgoing(ctx, tc.token), &accessv1.GetCallerRequest{}, grpc.WaitForReady(true))
		mustWork(t, err)
		if got.GetAuthorityId() != authority || got.GetAccessAdmin() || got.GetSubjectId() != tc.actor.SubjectID || got.GetPrincipalKind() != string(tc.actor.Kind) || !slices.Equal(got.GetNamespaces(), tc.want) {
			t.Fatalf("unexpected caller view: %v", got)
		}
	}
	if _, err := client.GetCaller(ctx, &accessv1.GetCallerRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated discovery: %v", err)
	}
}
