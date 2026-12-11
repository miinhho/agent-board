package app

import (
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"slices"
	"strings"
	"testing"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestGetCallerOnInboxOnlyDeployment(t *testing.T) {
	alice := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	bob := identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.User, SubjectID: "bob"}}
	worker := identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "alice"}}
	aliceToken, bobToken, workerToken := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("w", 32)
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Inbox: &inboxSettings{}},
		[]fixtureCredential{{aliceToken, alice}, {bobToken, bob}, {workerToken, worker}}, alice)
	alice.Namespace = "green"
	fixtureMember(&cfg, alice)
	client := accessv1.NewAccessServiceClient(testConnection(t, startRole(t, Inbox, cfg)))
	for _, tc := range []struct {
		token string
		actor identity.Actor
		want  []string
	}{
		{aliceToken, alice, []string{"green", "red"}},
		{bobToken, bob, []string{"blue"}},
		{workerToken, worker, []string{"blue"}},
	} {
		got, err := client.GetCaller(rpcauth.Outgoing(t.Context(), tc.token), &accessv1.GetCallerRequest{})
		mustWork(t, err)
		if got.GetSubjectId() != tc.actor.SubjectID || got.GetPrincipalKind() != string(tc.actor.Kind) || !slices.Equal(got.GetNamespaces(), tc.want) {
			t.Fatalf("unexpected caller view: %v", got)
		}
	}
	if _, err := client.GetCaller(t.Context(), &accessv1.GetCallerRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated discovery: %v", err)
	}
}
