package app

import (
	"context"
	"strings"
	"testing"
	"time"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestInboxRoleAuthenticatesPublisherAndConsumer(t *testing.T) {
	user := identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "user", Kind: identity.User}}
	work := identity.Actor{Namespace: "red", Principal: identity.Principal{SubjectID: "execution", Kind: identity.Workload}}
	publisherToken := strings.Repeat("p", 32)
	consumerToken := strings.Repeat("c", 32)
	cfg := fixtureAdmission(serviceSettings{
		DataDir:   t.TempDir(),
		Inbox:     &inboxSettings{LeaseDuration: "1m"},
		Gateway:   &gatewaySettings{Database: &databaseSettings{Driver: "postgres", DSN: "not a DSN"}},
		Workspace: &workspaceSettings{URL: "not-a-provider-url"},
	}, []fixtureCredential{{Token: publisherToken, Principal: user}, {Token: consumerToken, Principal: work}})
	server := startRole(t, Inbox, cfg)
	conn, err := dialService(server.listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	publisher := rpcauth.Outgoing(ctx, publisherToken)
	consumer := rpcauth.Outgoing(ctx, consumerToken)
	client := inboxv1.NewInboxServiceClient(conn)
	request := &inboxv1.PublishRequest{Namespace: user.Namespace, Topic: "events", MessageId: "id", Payload: []byte(`{"subject":"execution"}`)}
	if _, err := client.Publish(ctx, request); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated publish: %v", err)
	}
	if _, err := client.Subscribe(consumer, &inboxv1.SubscribeRequest{Namespace: user.Namespace, Topic: "events", SubscriptionId: "waits"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Subscribe(consumer, &inboxv1.SubscribeRequest{Namespace: user.Namespace, Topic: "events", SubscriptionId: "traced"}); err != nil {
		t.Fatal(err)
	}
	const parent = "00-abcdef0123456789abcdef0123456789-abcdef0123456789-01"
	tracedPublisher := metadata.AppendToOutgoingContext(publisher, tracecontext.Header, parent)
	if _, err := client.Publish(tracedPublisher, request); err != nil {
		t.Fatal(err)
	}
	claim := &inboxv1.ClaimRequest{Namespace: user.Namespace, SubscriptionId: "waits"}
	if _, err := client.Claim(publisher, claim); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("user claiming workload subscription: %v", err)
	}
	// A valid public consumer may advertise a limit that fits normal gRPC
	// framing but not the experimental peer trailer plus gRPC status.
	tight, err := dialService(server.listener.Addr().String(), grpc.WithMaxHeaderListSize(150))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, tight.Close()) })
	var trailer metadata.MD
	response, err := inboxv1.NewInboxServiceClient(tight).Claim(consumer, claim, grpc.Trailer(&trailer))
	if err != nil {
		t.Fatal(err)
	}
	if len(trailer.Get(grpctransport.InboxPublisherTraceparent)) != 0 {
		t.Fatal("public Claim received peer-only publisher metadata")
	}
	delivery := response.GetDelivery()
	if delivery.GetMessageId() != "id" || delivery.GetLease().GetNamespace() != user.Namespace ||
		delivery.GetPublisherSubjectId() != user.SubjectID || delivery.GetPublisherKind() != string(identity.User) {
		t.Fatalf("delivery did not identify the verified unswapped publisher: %v", delivery)
	}
	if _, err := client.Ack(consumer, &inboxv1.AckRequest{Namespace: user.Namespace, Lease: delivery.GetLease()}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Ack(consumer, &inboxv1.AckRequest{Namespace: user.Namespace, Lease: delivery.GetLease()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("settlement replay did not produce a stale lease: %v", err)
	}
	optedIn := metadata.AppendToOutgoingContext(consumer, grpctransport.InboxWantTraceparent, "1")
	response, err = client.Claim(optedIn, &inboxv1.ClaimRequest{Namespace: user.Namespace, SubscriptionId: "traced"}, grpc.Trailer(&trailer))
	mustWork(t, err)
	if delivery := response.GetDelivery(); delivery.GetMessageId() != "id" || grpctransport.SingleInboxTraceparent(trailer.Get(grpctransport.InboxPublisherTraceparent)) != parent {
		t.Fatalf("peer claim did not receive the persisted publisher parent: %v", delivery)
	}
	_, err = client.Ack(consumer, &inboxv1.AckRequest{Namespace: user.Namespace, Lease: response.GetDelivery().GetLease()})
	mustWork(t, err)
	for _, publication := range []struct {
		id      string
		headers []string
	}{{"missing", nil}, {"malformed", []string{"not a parent"}}, {"duplicate", []string{parent, parent}}} {
		carrier := metadata.MD{tracecontext.Header: publication.headers}
		ctx := rpcauth.Outgoing(metadata.NewOutgoingContext(ctx, carrier), publisherToken)
		_, err := client.Publish(ctx, &inboxv1.PublishRequest{Namespace: user.Namespace, Topic: "events", MessageId: publication.id})
		mustWork(t, err)
		response, err := client.Claim(optedIn, &inboxv1.ClaimRequest{Namespace: user.Namespace, SubscriptionId: "traced"}, grpc.Trailer(&trailer))
		mustWork(t, err)
		if response.GetDelivery().GetMessageId() != publication.id || len(trailer.Get(grpctransport.InboxPublisherTraceparent)) != 0 {
			t.Fatalf("%s parent affected delivery or leaked into its trailer: %v", publication.id, response)
		}
		_, err = client.Ack(consumer, &inboxv1.AckRequest{Namespace: user.Namespace, Lease: response.GetDelivery().GetLease()})
		mustWork(t, err)
	}
}
