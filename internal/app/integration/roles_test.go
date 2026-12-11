package integration

import (
	"context"
	"github.com/miinhho/agent-board/internal/access"
	"google.golang.org/grpc/credentials"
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newInstalledFixture(t)
	store, admin := openAccessFixture(t, ctx, f.dir)
	const namespace = "red"
	createInstalledNamespaces(t, ctx, store, admin, namespace)
	user := identity.Actor{Namespace: namespace, Principal: addInstalledPrincipal(t, ctx, store, admin, "user", identity.User, namespace, access.Member)}
	worker := addInstalledPrincipal(t, ctx, store, admin, "execution", identity.Workload, namespace, access.Member)
	publisherToken := issueInstalledBearer(t, ctx, store, admin, "user", user.Principal)
	consumerToken := issueInstalledBearer(t, ctx, store, admin, "execution", worker)
	authority := store.AuthorityID()
	mustWork(t, store.Close())
	inboxRPC := f.listener("inbox")
	doc := installedAccessDocument(authority, f.listener("access"))
	doc.Roles = append(doc.Roles, "inbox")
	doc.Listeners["inbox"] = inboxRPC
	doc.Inbox = installedFields{"database": installedDatabase("inbox"), "lease_duration": "1m"}
	f.start(ctx, f.writeJSON("inbox.json", doc))
	conn := dialInstalledRPC(t, inboxRPC.GRPC, f.clientTLS())
	publisher := rpcauth.Outgoing(ctx, publisherToken)
	consumer := rpcauth.Outgoing(ctx, consumerToken)
	client := inboxv1.NewInboxServiceClient(conn)
	request := &inboxv1.PublishRequest{Namespace: user.Namespace, Topic: "events", MessageId: "id", Payload: []byte(`{"subject":"execution"}`)}
	if _, err := client.Publish(ctx, request, grpc.WaitForReady(true)); status.Code(err) != codes.Unauthenticated {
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
	tight, err := grpc.NewClient(inboxRPC.GRPC, grpc.WithNoProxy(), grpc.WithTransportCredentials(credentials.NewTLS(f.clientTLS())), grpc.WithDefaultCallOptions(grpc.WaitForReady(true)), grpc.WithMaxHeaderListSize(150))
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
