package app

import (
	"net/http"
	"strings"
	"testing"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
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
	publisher := outgoingCredential(ctx, aliceToken)
	consumer := outgoingCredential(ctx, workerToken)
	redOnly := outgoingCredential(ctx, bobToken)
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
	blueAdmin := outgoingCredential(ctx, blueToken)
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
	for _, path := range []string{"/blue/tools", "/blue/agent", "/blue%2ftools"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+web.address.String()+path+"?namespace=red", strings.NewReader(`{}`))
		mustWork(t, err)
		req.Header.Set("Authorization", "Bearer "+bobToken)
		req.Header.Set("X-Agent-Board-Namespace", "red")
		res, err := http.DefaultClient.Do(req)
		mustWork(t, err)
		_ = res.Body.Close()
		if res.StatusCode != http.StatusForbidden {
			t.Fatalf("route %s escaped namespace policy: %s", path, res.Status)
		}
	}
}
