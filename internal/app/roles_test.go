package app

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
	"go.uber.org/fx"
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

func TestInboxTracedPublicationAtClaimLimit(t *testing.T) {
	user := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "publisher", Kind: identity.User}}
	worker := identity.Actor{Namespace: user.Namespace, Principal: identity.Principal{SubjectID: "consumer", Kind: identity.Workload}}
	publisherToken, consumerToken := strings.Repeat("p", 32), strings.Repeat("c", 32)
	cfg := fixtureAdmission(serviceSettings{
		DataDir: t.TempDir(),
		Inbox:   &inboxSettings{LeaseDuration: "1m"},
	}, []fixtureCredential{{Token: publisherToken, Principal: user}, {Token: consumerToken, Principal: worker}})
	server := startRole(t, Inbox, cfg)
	client := inboxv1.NewInboxServiceClient(testConnection(t, server))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const parent = "00-0123456789abcdef0123456789abcdef-1122334455667788-01"
	publisher := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, publisherToken), tracecontext.Header, parent)
	consumer := metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, consumerToken), grpctransport.InboxWantTraceparent, "1")
	longID := strings.Repeat("s", 1024)
	if _, err := client.Subscribe(consumer, &inboxv1.SubscribeRequest{Namespace: user.Namespace, Topic: "events", SubscriptionId: longID + "s"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized subscription ID: %v", err)
	}
	if _, err := client.Subscribe(consumer, &inboxv1.SubscribeRequest{Namespace: user.Namespace, Topic: "events", SubscriptionId: longID}); err != nil {
		t.Fatal(err)
	}
	// The default 4 MiB claim budget reserves 1024 bytes for the subscription
	// and 128 for the lease and framing, in addition to the attested identity.
	const messageID = "large"
	maxPayload := (4 << 20) - len(longID) - 128 - len(messageID) - len(user.Namespace) - len(user.SubjectID) - len(user.Kind)
	large := &inboxv1.PublishRequest{Namespace: user.Namespace, Topic: "events", MessageId: messageID, Payload: bytes.Repeat([]byte{0xa5}, maxPayload+1)}
	if _, err := client.Publish(publisher, large); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("publication that cannot be claimed: %v", err)
	}
	large.Payload = large.Payload[:maxPayload]
	if _, err := client.Publish(publisher, large); err != nil {
		t.Fatal(err)
	}
	var trailer metadata.MD
	response, err := client.Claim(consumer, &inboxv1.ClaimRequest{Namespace: user.Namespace, SubscriptionId: longID}, grpc.Trailer(&trailer))
	mustWork(t, err)
	d := response.GetDelivery()
	if d.GetMessageId() != messageID || !bytes.Equal(d.GetPayload(), large.Payload) ||
		d.GetLease().GetNamespace() != user.Namespace || d.GetPublisherSubjectId() != user.SubjectID || d.GetPublisherKind() != string(user.Kind) {
		t.Fatalf("claim returned message %q (%d bytes) from %q/%q/%q", d.GetMessageId(), len(d.GetPayload()), d.GetLease().GetNamespace(), d.GetPublisherSubjectId(), d.GetPublisherKind())
	}
	if parents := trailer.Get(grpctransport.InboxPublisherTraceparent); len(parents) != 1 || parents[0] != parent {
		t.Fatalf("publisher trace trailer = %q, want %q", parents, parent)
	}
	lease := d.GetLease()
	if lease.GetSubscriptionId() != longID || lease.GetExpiresAt() == nil || !lease.GetExpiresAt().IsValid() {
		t.Fatal("claim omitted the full subscription ID or lease expiry")
	}
	_, err = client.Ack(consumer, &inboxv1.AckRequest{Namespace: user.Namespace, Lease: lease})
	mustWork(t, err)
}

func writeTestSettings(t *testing.T, settings serviceSettings) string {
	t.Helper()
	data, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "service.json")
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func startRole(t *testing.T, role Role, settings serviceSettings, extra ...fx.Option) *transport {
	t.Helper()
	file := writeTestSettings(t, settings)
	config := Config{Role: role, Listen: "127.0.0.1:0", ConfigFile: file}
	options, err := configuredOptions(config)
	if err != nil {
		t.Fatal(err)
	}
	var transport *transport
	application := fx.New(options, fx.Populate(&transport), fx.NopLogger, fx.Options(extra...))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := application.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := application.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return transport
}
