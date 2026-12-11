package integration

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestNamespaceAdmissionAcrossRPCAndHTTP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	f := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, f.dir)
	createInstalledNamespaces(t, ctx, store, admin, "red", "blue")
	alice := addInstalledPrincipal(t, ctx, store, admin, "alice", identity.User, "red", access.Operator)
	bob := addInstalledPrincipal(t, ctx, store, admin, "bob", identity.User, "red", access.Member)
	worker := addInstalledPrincipal(t, ctx, store, admin, "worker", identity.Workload, "red", access.Member)
	blueOp := addInstalledPrincipal(t, ctx, store, admin, "blue-admin", identity.User, "blue", access.Operator)
	for _, p := range []identity.Principal{alice, worker} {
		_, err := store.SetAssignment(ctx, admin, "blue-"+p.SubjectID, p, "blue", access.Member)
		mustWork(t, err)
	}
	aliceToken := issueInstalledBearer(t, ctx, store, admin, "alice", alice)
	bobToken := issueInstalledBearer(t, ctx, store, admin, "bob", bob)
	workerToken := issueInstalledBearer(t, ctx, store, admin, "worker", worker)
	blueToken := issueInstalledBearer(t, ctx, store, admin, "blue-admin", blueOp)
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	inboxRPC, gatewayRPC, web := f.listener("inbox"), f.listener("gateway"), f.listener("gateway-http")
	doc := installedAccessDocument(authority, f.listener("access"))
	doc.Roles = append(doc.Roles, "inbox", "gateway")
	doc.Listeners["inbox"], doc.Listeners["gateway"] = inboxRPC, gatewayRPC
	doc.Inbox = installedFields{"database": installedDatabase("inbox")}
	doc.Gateway = installedFields{"database": installedDatabase("gateway"), "http": web, "upstream_ca": installedRootFile,
		"mcp_paths": installedFields{"/blue/tools": installedFields{"namespace": "blue", "virtual_server_id": "catalog"}},
		"a2a_paths": installedFields{"/blue/agent": installedFields{"namespace": "blue", "capability_id": "assist"}},
	}
	f.start(ctx, f.writeJSON("namespace.json", doc))
	inbox := inboxv1.NewInboxServiceClient(dialInstalledRPC(t, inboxRPC.GRPC, f.clientTLS()))
	gateway := gatewayv1.NewGatewayServiceClient(dialInstalledRPC(t, gatewayRPC.GRPC, f.clientTLS()))
	publisher := rpcauth.Outgoing(ctx, aliceToken)
	consumer := rpcauth.Outgoing(ctx, workerToken)
	redOnly := rpcauth.Outgoing(ctx, bobToken)
	for _, ns := range []string{"red", "blue"} {
		operator := publisher
		if ns == "blue" {
			operator = rpcauth.Outgoing(ctx, blueToken)
		}
		_, err := inbox.RegisterSubscription(operator, &inboxv1.RegisterSubscriptionRequest{Namespace: ns, Topic: "same", SubscriptionId: "shared", WorkloadId: worker.SubjectID}, grpc.WaitForReady(true))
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
		endpoint := "https://upstream.test/" + ns
		_, err := gateway.PutUpstream(admin, &gatewayv1.PutUpstreamRequest{Namespace: ns, Upstream: &gatewayv1.Upstream{
			Id: "registry", Endpoint: endpoint, Protocol: gatewayv1.Protocol_PROTOCOL_A2A,
		}}, grpc.WaitForReady(true))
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
	httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true, TLSClientConfig: f.clientTLS()}}
	for _, path := range []string{"/blue/tools", "/blue/agent", "/blue%2ftools"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+web.GRPC+path+"?namespace=red", strings.NewReader(`{}`))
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
