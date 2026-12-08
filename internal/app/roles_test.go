package app

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.uber.org/fx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInboxRoleAuthenticatesPublisherAndConsumer(t *testing.T) {
	user := identity.Principal{TenantID: "red", SubjectID: "user", Kind: identity.User}
	work := identity.Principal{TenantID: "red", SubjectID: "execution", Kind: identity.Workload}
	publisherToken := strings.Repeat("p", 32)
	consumerToken := strings.Repeat("c", 32)
	cfg := serviceSettings{
		DataDir: t.TempDir(),
		Credentials: []auth.Credential{
			{Token: publisherToken, Principal: user}, {Token: consumerToken, Principal: work},
		},
		Inbox:     &inboxSettings{LeaseDuration: "1m"},
		Workspace: &workspaceSettings{URL: "not-a-provider-url"},
	}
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
	publisher := outgoingCredential(ctx, publisherToken)
	consumer := outgoingCredential(ctx, consumerToken)
	client := inboxv1.NewInboxServiceClient(conn)
	request := &inboxv1.PublishRequest{Topic: "events", MessageId: "id", Payload: []byte(`{"subject":"execution"}`)}
	if _, err := client.Publish(ctx, request); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated publish: %v", err)
	}
	if _, err := client.Subscribe(consumer, &inboxv1.SubscribeRequest{Topic: "events", SubscriptionId: "waits"}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Publish(publisher, request); err != nil {
		t.Fatal(err)
	}
	claim := &inboxv1.ClaimRequest{SubscriptionId: "waits"}
	if _, err := client.Claim(publisher, claim); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("user claiming workload subscription: %v", err)
	}
	response, err := client.Claim(consumer, claim)
	if err != nil {
		t.Fatal(err)
	}
	delivery := response.GetDelivery()
	if delivery.GetMessageId() != "id" || delivery.GetPublisherSubjectId() != user.SubjectID || delivery.GetPublisherKind() != string(identity.User) {
		t.Fatalf("delivery did not identify the verified unswapped publisher: %v", delivery)
	}
	if _, err := client.Ack(consumer, &inboxv1.AckRequest{Lease: delivery.GetLease()}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Ack(consumer, &inboxv1.AckRequest{Lease: delivery.GetLease()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("settlement replay did not produce a stale lease: %v", err)
	}

	longID := strings.Repeat("s", 1024)
	if _, err := client.Subscribe(consumer, &inboxv1.SubscribeRequest{Topic: "events", SubscriptionId: longID + "s"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized subscription ID: %v", err)
	}
	if _, err := client.Subscribe(consumer, &inboxv1.SubscribeRequest{Topic: "events", SubscriptionId: longID}); err != nil {
		t.Fatal(err)
	}
	large := &inboxv1.PublishRequest{Topic: "events", MessageId: "large", Payload: make([]byte, (4<<20)-64)}
	if _, err := client.Publish(publisher, large); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("publication that cannot be claimed: %v", err)
	}
	large.Payload = large.Payload[:(4<<20)-4096]
	if _, err := client.Publish(publisher, large); err != nil {
		t.Fatal(err)
	}
	response, err = client.Claim(consumer, &inboxv1.ClaimRequest{SubscriptionId: longID})
	if err != nil || response.GetDelivery().GetMessageId() != "large" ||
		len(response.GetDelivery().GetPayload()) != len(large.Payload) {
		t.Fatalf("large accepted publication was not claimable: %v", err)
	}
}

func startRole(t *testing.T, role Role, settings serviceSettings) *transport {
	t.Helper()
	data, err := json.Marshal(settings)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "service.json")
	if err := os.WriteFile(file, data, 0o600); err != nil {
		t.Fatal(err)
	}
	config := Config{Role: role, Listen: "127.0.0.1:0", ConfigFile: file}
	options, err := configuredOptions(config)
	if err != nil {
		t.Fatal(err)
	}
	var transport *transport
	application := fx.New(options, fx.Populate(&transport), fx.NopLogger)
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
