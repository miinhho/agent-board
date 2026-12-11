package app

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/rpcauth"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"go.uber.org/fx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestNamespaceAdmissionAcrossRPCAndHTTP(t *testing.T) {
	alice := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "alice"}}
	bob := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.User, SubjectID: "bob"}}
	worker := identity.Actor{Namespace: "red", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	blueOp := identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.User, SubjectID: "admin"}}
	aliceToken, bobToken, workerToken, blueToken := strings.Repeat("a", 32), strings.Repeat("b", 32), strings.Repeat("w", 32), strings.Repeat("x", 32)
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Inbox: &inboxSettings{}, Gateway: &gatewaySettings{
		HTTPListen: "127.0.0.1:0", MCP: map[string]mcpRoute{"/blue/tools": {Namespace: "blue", VirtualServerID: "catalog"}},
		A2A: map[string]a2aRoute{"/blue/agent": {Namespace: "blue", CapabilityID: "assist"}},
	}}, []fixtureCredential{{aliceToken, alice}, {bobToken, bob}, {workerToken, worker}, {blueToken, blueOp}}, alice, blueOp)
	for _, actor := range []identity.Actor{alice, worker} {
		actor.Namespace = "blue"
		fixtureMember(&cfg, actor)
	}
	var web *gatewayHTTP
	server := startRole(t, "gateway,inbox", cfg, fx.Populate(&web))
	conn := testConnection(t, server)
	inbox, gateway := inboxv1.NewInboxServiceClient(conn), gatewayv1.NewGatewayServiceClient(conn)
	ctx := t.Context()
	publisher := rpcauth.Outgoing(ctx, aliceToken)
	consumer := rpcauth.Outgoing(ctx, workerToken)
	redOnly := rpcauth.Outgoing(ctx, bobToken)
	for _, ns := range []string{"red", "blue"} {
		_, err := inbox.Subscribe(consumer, &inboxv1.SubscribeRequest{Namespace: ns, Topic: "same", SubscriptionId: "shared"})
		mustWork(t, err)
		publication := &inboxv1.PublishRequest{Namespace: ns, Topic: "same", MessageId: "same-id", Payload: []byte(ns)}
		_, err = inbox.Publish(publisher, publication)
		mustWork(t, err)
		_, err = inbox.Publish(publisher, publication)
		mustWork(t, err)
	}
	for _, tc := range []struct {
		ns   string
		want codes.Code
	}{{"", codes.InvalidArgument}, {"Blue", codes.InvalidArgument}, {"blue", codes.PermissionDenied}, {"unknown", codes.PermissionDenied}} {
		_, err := inbox.Publish(metadata.AppendToOutgoingContext(redOnly, "x-agent-board-namespace", "red"), &inboxv1.PublishRequest{Namespace: tc.ns, Topic: "same", MessageId: "foreign"})
		if got := status.Code(err); got != tc.want {
			t.Fatalf("publish namespace %q: got %s (%v), want %s", tc.ns, got, err, tc.want)
		}
	}
	red, err := inbox.Claim(consumer, &inboxv1.ClaimRequest{Namespace: "red", SubscriptionId: "shared"})
	mustWork(t, err)
	blue, err := inbox.Claim(consumer, &inboxv1.ClaimRequest{Namespace: "blue", SubscriptionId: "shared"})
	mustWork(t, err)
	for ns, item := range map[string]*inboxv1.Delivery{"red": red.GetDelivery(), "blue": blue.GetDelivery()} {
		if item.GetLease().GetNamespace() != ns || string(item.GetPayload()) != ns || item.GetPublisherSubjectId() != alice.SubjectID {
			t.Fatalf("claim %s returned wrong scope or publisher: %v", ns, item)
		}
	}
	lease := red.GetDelivery().GetLease()
	if _, err := inbox.Ack(consumer, &inboxv1.AckRequest{Namespace: "blue", Lease: lease}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("foreign lease accepted: %v", err)
	}
	foreign := proto.CloneOf(lease)
	foreign.Namespace = "blue"
	if _, err := inbox.Ack(consumer, &inboxv1.AckRequest{Namespace: "blue", Lease: foreign}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("forged lease scope was not stale: %v", err)
	}
	for _, item := range []*inboxv1.Delivery{red.GetDelivery(), blue.GetDelivery()} {
		lease := item.GetLease()
		_, err := inbox.Ack(consumer, &inboxv1.AckRequest{Namespace: lease.GetNamespace(), Lease: lease})
		mustWork(t, err)
		post, err := inbox.Claim(consumer, &inboxv1.ClaimRequest{Namespace: lease.GetNamespace(), SubscriptionId: "shared"})
		mustWork(t, err)
		if post.GetDelivery() != nil {
			t.Fatalf("replay or denied publication delivered: %v", post.GetDelivery())
		}
	}
	blueAdmin := rpcauth.Outgoing(ctx, blueToken)
	for _, ns := range []string{"red", "blue"} {
		admin := publisher
		if ns == "blue" {
			admin = blueAdmin
		}
		endpoint := "http://127.0.0.1:43123/" + ns
		_, err := gateway.PutUpstream(admin, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{
			Id: "registry", Endpoint: endpoint, Protocol: gatewayv1.Protocol_PROTOCOL_A2A,
		}})
		mustWork(t, err)
		got, err := gateway.ListUpstreams(admin, &gatewayv1.ListUpstreamsRequest{Namespace: ns})
		mustWork(t, err)
		if items := got.GetUpstreams(); len(items) != 1 || items[0].GetEndpoint() != endpoint {
			t.Fatalf("registry %s returned another scope: %v", ns, got)
		}
	}
	if _, err := gateway.ListUpstreams(publisher, &gatewayv1.ListUpstreamsRequest{Namespace: "blue"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("admission conferred operator permission: %v", err)
	}
	httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	for _, path := range []string{"/blue/tools", "/blue/agent", "/blue%2ftools"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+web.address.String()+path+"?namespace=red", strings.NewReader(`{}`))
		mustWork(t, err)
		req.Header.Set("Authorization", "Bearer "+bobToken)
		req.Header.Set("X-Agent-Board-Namespace", "red")
		res, err := httpClient.Do(req)
		mustWork(t, err)
		_, readErr := io.Copy(io.Discard, res.Body)
		closeErr := res.Body.Close()
		mustWork(t, readErr)
		mustWork(t, closeErr)
		if res.StatusCode != http.StatusForbidden {
			t.Fatalf("route %s escaped namespace policy: %s", path, res.Status)
		}
	}
}

func TestTrackedWorkspaceDelegationBindsNamespace(t *testing.T) {
	owner := identity.Actor{Namespace: "blue", Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
	worker := identity.Actor{Namespace: owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "execution"}}
	otherOwner, otherWorker := owner, worker
	otherOwner.Namespace, otherWorker.Namespace = "red", "red"
	userToken, workerToken, secret := strings.Repeat("u", 32), strings.Repeat("w", 32), strings.Repeat("d", 32)
	commands := make(chan workflowCommand, 1)
	var providerCalls atomic.Int64
	provider := workflowProvider(t, commands, nil, &providerCalls)
	t.Cleanup(provider.Close)
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(), WorkspaceDelegation: secret,
		Workspace: &workspaceSettings{URL: provider.URL, AllowLoopbackHTTP: true, DefaultImage: "test:image"},
	}, []fixtureCredential{{userToken, owner}, {workerToken, worker}})
	fixtureMember(&cfg, otherOwner)
	fixtureMember(&cfg, otherWorker)
	client := workspacev1.NewWorkspaceServiceClient(testConnection(t, startRole(t, Workspace, cfg)))
	created, err := client.CreateWorkspace(rpcauth.Outgoing(t.Context(), userToken), &workspacev1.CreateWorkspaceRequest{
		Namespace: owner.Namespace, OperationId: "protected",
	})
	mustWork(t, err)
	id := created.GetWorkspace().GetId()
	delegation, err := auth.NewDelegation(secret)
	mustWork(t, err)
	contextFor := func(user identity.Actor, stop bool) context.Context {
		t.Helper()
		token, err := delegation.IssueAttempt(user, worker.SubjectID, id, "attempt", stop, time.Now())
		mustWork(t, err)
		return metadata.AppendToOutgoingContext(rpcauth.Outgoing(t.Context(), workerToken), grpctransport.WorkspaceDelegationHeader, token)
	}
	prior := providerCalls.Load()
	run := &workspacev1.RunCommandRequest{Namespace: owner.Namespace, WorkspaceId: id, AttemptId: "attempt", Argv: []string{"checked-command"}}
	if _, err := client.RunCommand(contextFor(otherOwner, false), run); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("tracked launch accepted the wrong signed namespace: %v", err)
	}
	if _, err := client.StopAttemptCommand(contextFor(otherOwner, true), &workspacev1.StopAttemptCommandRequest{
		Namespace: owner.Namespace, WorkspaceId: id, AttemptId: run.AttemptId,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("tracked stop accepted the wrong signed namespace: %v", err)
	}
	if got := providerCalls.Load(); got != prior {
		t.Fatalf("denied calls reached the Workspace provider: %d -> %d", prior, got)
	}
	result, err := client.RunCommand(contextFor(owner, false), run)
	mustWork(t, err)
	if result.GetExitCode() != 0 {
		t.Fatalf("correctly delegated command exited with %d", result.GetExitCode())
	}
	select {
	case command := <-commands:
		if len(command.Argv) != 1 || command.Argv[0] != "checked-command" {
			t.Fatalf("unexpected provider dispatch: %+v", command)
		}
	default:
		t.Fatal("successful delegated launch did not dispatch a provider command")
	}
}
