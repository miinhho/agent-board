//go:build sdk_e2e

package agentboard_test

import (
	"bytes"
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/miinhho/agent-board/gen/go/execution/v1"
	agentboard "github.com/miinhho/agent-board/sdk/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInboxService(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const topic, sub, message = "go-topic", "go-subscription", "go-message"
	namespace := fixtureEnv(t, "SDK_E2E_NAMESPACE")
	endpoint := fixtureEndpoint(t, "SDK_INBOX", "SDK_OPERATOR_TOKEN")
	operator := fixtureClient(t, agentboard.Config{Namespace: namespace, Inbox: endpoint}).Inbox
	operatorDefault := agentboard.Endpoint{Target: endpoint.Target, Token: endpoint.Token, TLS: *endpoint.TLS}
	endpoint.Token = fixtureEnv(t, "SDK_WORKLOAD_TOKEN")
	workerConfig := agentboard.Config{Namespace: namespace, Endpoint: operatorDefault, Inbox: endpoint}
	worker := fixtureClient(t, workerConfig).Inbox

	registered, err := operator.RegisterSubscriptionWithReceipt(ctx, topic, sub, "worker")
	if err != nil || registered.SubscriptionID != sub {
		t.Fatalf("register subscription %q: got %+v, %v", sub, registered, err)
	}
	assertEmpty := func(inbox *agentboard.Inbox) {
		t.Helper()
		if delivery, err := inbox.Claim(ctx, sub); delivery != nil || err != nil {
			t.Fatalf("expected authorized empty claim, got %+v, %v", delivery, err)
		}
	}
	assertEmpty(worker)

	payload := []byte{0, 0xfe, 0x80, 'A'}
	published, err := operator.PublishWithReceipt(ctx, topic, message, payload)
	if err != nil || published.MessageID != message {
		t.Fatalf("publish %q: got %+v, %v", message, published, err)
	}
	if delivery, err := operator.Claim(ctx, sub); delivery != nil || status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected publisher claim to be denied, got %+v, %v", delivery, err)
	}
	delivery, err := worker.Claim(ctx, sub)
	if err != nil || delivery == nil || delivery.ID == "" || delivery.MessageID != message ||
		delivery.Namespace() != namespace || delivery.SubscriptionID != sub || delivery.PublisherSubjectID != "operator" ||
		delivery.ExpiresAt.IsZero() || !bytes.Equal(delivery.Payload, payload) {
		t.Fatalf("claim %q: got %+v, %v", message, delivery, err)
	}
	if err := delivery.Ack(ctx); err != nil {
		t.Fatalf("ack delivery %q: %v", delivery.ID, err)
	}
	detail, err := operator.GetDelivery(ctx, sub, delivery.ID)
	if err != nil || detail.Delivery.DeliveryID != delivery.ID || detail.Delivery.MessageID != message ||
		detail.Delivery.State != string(agentboard.DeliveryAcked) {
		t.Fatalf("inspect acked delivery %q: got %+v, %v", delivery.ID, detail, err)
	}
	acked := detail.Delivery
	if err := delivery.Ack(ctx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("repeat ack: expected FailedPrecondition, got %v", err)
	}
	assertEmpty(worker)

	closingClient := fixtureClient(t, workerConfig)
	const closeMessage = "go-live-on-close"
	if err := operator.Publish(ctx, topic, closeMessage, payload); err != nil {
		t.Fatalf("publish close scenario message: %v", err)
	}
	lease, err := closingClient.Inbox.Claim(ctx, sub)
	if err != nil || lease == nil || lease.MessageID != closeMessage {
		t.Fatalf("claim close scenario message: got %+v, %v", lease, err)
	}
	if err := closingClient.Close(); err != nil {
		t.Fatalf("close client with live lease: %v", err)
	}
	if err := lease.Ack(ctx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ack through closed client: expected FailedPrecondition, got %v", err)
	}
	detail, err = operator.GetDelivery(ctx, sub, lease.ID)
	if err != nil || detail.Delivery.DeliveryID != lease.ID || detail.Delivery.MessageID != closeMessage ||
		detail.Delivery.State != string(agentboard.DeliveryPending) {
		t.Fatalf("inspect delivery after closing claimant: got %+v, %v", detail, err)
	}

	first, err := operator.ListDeliveries(ctx, sub, "", 1)
	if err != nil || len(first.Deliveries) != 1 || first.Deliveries[0] != acked || first.NextAfterDeliveryID != acked.DeliveryID {
		t.Fatalf("first delivery page: want acked delivery %q and its cursor, got %+v, %v", acked.DeliveryID, first, err)
	}
	next, err := operator.ListDeliveries(ctx, sub, first.NextAfterDeliveryID, 1)
	if err != nil || len(next.Deliveries) != 1 || next.Deliveries[0] != detail.Delivery || next.NextAfterDeliveryID != "" {
		t.Fatalf("continued delivery page: want pending delivery %q and no cursor, got %+v, %v", lease.ID, next, err)
	}
	assertEmpty(worker)
}

func TestAssignmentService(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const owner, workload = "owner", "worker"
	namespace := fixtureEnv(t, "SDK_E2E_NAMESPACE")
	inbox := fixtureEndpoint(t, "SDK_INBOX", "SDK_WORKLOAD_TOKEN")
	execution := fixtureClient(t, agentboard.Config{
		Namespace: namespace,
		Endpoint:  agentboard.Endpoint{Target: inbox.Target, Token: inbox.Token, TLS: *inbox.TLS},
		Execution: fixtureEndpoint(t, "SDK_ASSIGNMENT", "SDK_OPERATOR_TOKEN"),
	}).Execution

	assertAssignment := func(assignment *agentboard.WorkloadAssignment, wantWorkload string, wantRevision int64) {
		t.Helper()
		if assignment.GetNamespace() != namespace || assignment.GetOwnerId() != owner ||
			assignment.GetWorkloadId() != wantWorkload || assignment.GetRevision() != wantRevision {
			t.Fatalf("assignment for %s/%s: want workload %q revision %d, got %v", namespace, owner, wantWorkload, wantRevision, assignment)
		}
	}
	assertCurrent := func(wantWorkload string, wantRevision int64) {
		t.Helper()
		assignment, err := execution.GetWorkloadAssignment(ctx, owner)
		if err != nil {
			t.Fatalf("get assignment: %v", err)
		}
		assertAssignment(assignment, wantWorkload, wantRevision)
	}
	assertCurrent("", 0)
	set, err := execution.SetWorkloadAssignment(ctx, owner, workload, "go-set", 0)
	if err != nil || set.GetAction() != executionv1.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_SET ||
		set.GetRequestId() != "go-set" || set.GetExpectedRevision() != 0 {
		t.Fatalf("set assignment: got %v, %v", set, err)
	}
	assertAssignment(set.GetAssignment(), workload, 1)
	if _, err := execution.ClearWorkloadAssignment(ctx, owner, "go-stale-clear", 0); status.Code(err) != codes.Aborted {
		t.Fatalf("stale clear: expected Aborted, got %v", err)
	}
	assertCurrent(workload, 1)
	clear, err := execution.ClearWorkloadAssignment(ctx, owner, "go-clear", 1)
	if err != nil || clear.GetAction() != executionv1.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_CLEAR ||
		clear.GetRequestId() != "go-clear" || clear.GetExpectedRevision() != 1 {
		t.Fatalf("clear assignment: got %v, %v", clear, err)
	}
	assertAssignment(clear.GetAssignment(), "", 2)
	assertCurrent("", 2)
}

func TestWorkspacePolicyService(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	namespace := fixtureEnv(t, "SDK_POLICY_NAMESPACE")
	operatorEndpoint := fixtureEndpoint(t, "SDK_POLICY", "SDK_POLICY_OPERATOR_TOKEN")
	operator := fixtureClient(t, agentboard.Config{Namespace: namespace, Workspaces: operatorEndpoint}).Workspaces
	other := fixtureClient(t, agentboard.Config{Namespace: "east", Workspaces: operatorEndpoint}).Workspaces
	guestEndpoint := operatorEndpoint
	guestEndpoint.Token = fixtureEnv(t, "SDK_POLICY_GUEST_TOKEN")
	guest := fixtureClient(t, agentboard.Config{Namespace: namespace, Workspaces: guestEndpoint}).Workspaces
	initial := agentboard.WorkspaceCreatePolicySpec{
		DefaultImage: "policy:old", AllowedImages: []string{"policy:old"}, DefaultTTL: time.Minute, MaxTTL: time.Minute,
	}
	updated := agentboard.WorkspaceCreatePolicySpec{
		DefaultImage: "policy:new", AllowedImages: []string{"policy:new"}, DefaultTTL: 2 * time.Minute, MaxTTL: 2 * time.Minute,
	}
	assertNoPolicy := func() {
		t.Helper()
		if policy, err := operator.GetCreatePolicy(ctx); err != nil || policy != nil {
			t.Fatalf("expected no stored policy, got %+v, %v", policy, err)
		}
	}
	assertNoPolicy()
	if _, err := guest.SetCreatePolicy(ctx, "denied", 0, updated); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("guest policy mutation: expected PermissionDenied, got %v", err)
	}
	if _, err := other.SetCreatePolicy(ctx, "wrong-namespace", 0, updated); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cross-namespace policy mutation: expected PermissionDenied, got %v", err)
	}
	assertNoPolicy()

	first, err := operator.SetCreatePolicy(ctx, "initialize", 0, initial)
	if err != nil || first.Namespace != namespace || first.RequestID != "initialize" || first.ExpectedRevision != 0 ||
		first.Policy.Revision != 1 || !reflect.DeepEqual(first.Policy.Spec, initial) {
		t.Fatalf("initial policy receipt: got %+v, %v", first, err)
	}
	second, err := operator.SetCreatePolicy(ctx, "update", 1, updated)
	if err != nil || second.Namespace != namespace || second.RequestID != "update" || second.ExpectedRevision != 1 ||
		second.Policy.Revision != 2 || !reflect.DeepEqual(second.Policy.Spec, updated) {
		t.Fatalf("updated policy receipt: got %+v, %v", second, err)
	}
	if replay, err := operator.SetCreatePolicy(ctx, "initialize", 0, initial); err != nil || !reflect.DeepEqual(replay, first) {
		t.Fatalf("replay policy mutation: want original receipt %+v, got %+v, %v", first, replay, err)
	}
	if policy, err := operator.GetCreatePolicy(ctx); err != nil || !reflect.DeepEqual(policy, &second.Policy) {
		t.Fatalf("policy after replay: want %+v, got %+v, %v", second.Policy, policy, err)
	}
}

func fixtureEnv(t *testing.T, key string) string {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		t.Fatalf("missing fixture setting %s", key)
	}
	return value
}

func fixtureEndpoint(t *testing.T, prefix, tokenKey string) agentboard.EndpointOverride {
	t.Helper()
	target := fixtureEnv(t, prefix+"_ENDPOINT")
	pem, err := os.ReadFile(fixtureEnv(t, prefix+"_CA"))
	if err != nil || len(pem) == 0 {
		t.Fatalf("read nonempty %s_CA: %v", prefix, err)
	}
	return agentboard.EndpointOverride{Target: target, Token: fixtureEnv(t, tokenKey), TLS: &agentboard.TLS{RootCAPEM: pem}}
}

func fixtureClient(t *testing.T, config agentboard.Config) *agentboard.AgentBoard {
	t.Helper()
	app, err := agentboard.New(config)
	if err != nil {
		t.Fatalf("configure SDK client: %v", err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Errorf("close SDK client: %v", err)
		}
	})
	return app
}
