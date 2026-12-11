package grpctransport_test

import (
	"context"
	"strings"
	"testing"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInboxSearchRequiresScopedOperator(t *testing.T) {
	operator := identity.Actor{Namespace: "alpha", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	other := operator
	other.Namespace = "beta"
	worker := identity.Actor{Namespace: operator.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	publisher := identity.Actor{Namespace: operator.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "publisher"}}
	opToken, workerToken, userToken := strings.Repeat("o", 32), strings.Repeat("w", 32), strings.Repeat("p", 32)
	fixture := inboxRPCFixture(t, map[string]identity.Membership{
		operator.Namespace: {Members: []identity.Principal{operator.Principal, worker.Principal, publisher.Principal}, Operators: []identity.Principal{operator.Principal}},
		other.Namespace:    {Members: []identity.Principal{other.Principal, worker.Principal}, Operators: []identity.Principal{other.Principal}},
	}, auth.Credential{Token: opToken, Principal: operator.Principal}, auth.Credential{Token: workerToken, Principal: worker.Principal},
		auth.Credential{Token: userToken, Principal: publisher.Principal})
	client := inboxv1.NewInboxServiceClient(fixture(t)())
	admin := rpcauth.Outgoing(t.Context(), opToken)
	consume := rpcauth.Outgoing(t.Context(), workerToken)
	publish := rpcauth.Outgoing(t.Context(), userToken)
	register := func(namespace, id, topic string) {
		t.Helper()
		_, err := client.RegisterSubscription(admin, &inboxv1.RegisterSubscriptionRequest{Namespace: namespace, SubscriptionId: id, Topic: topic, WorkloadId: worker.SubjectID})
		mustWork(t, err)
	}
	const sub, topic = "selected", "jobs"
	register(operator.Namespace, "unmatched", "elsewhere")
	register(operator.Namespace, sub, topic)
	register(other.Namespace, "foreign", topic)
	for _, id := range []string{"before", "target"} {
		_, err := client.Publish(publish, &inboxv1.PublishRequest{Namespace: operator.Namespace, Topic: topic, MessageId: id})
		mustWork(t, err)
	}

	subs := &inboxv1.SearchSubscriptionsRequest{Namespace: operator.Namespace, SubscriptionId: sub, Topic: topic, PageSize: 1}
	deliveries := &inboxv1.SearchDeliveriesRequest{Namespace: operator.Namespace, SubscriptionId: sub, MessageId: "target", State: "pending", PageSize: 1}
	for _, denied := range []context.Context{consume, publish} {
		_, err := client.SearchSubscriptions(denied, subs)
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("non-operator search for known subscription: %v", err)
		}
		_, err = client.SearchDeliveries(denied, deliveries)
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("non-operator search for known delivery: %v", err)
		}
	}
	subPage, err := client.SearchSubscriptions(admin, subs)
	mustWork(t, err)
	if len(subPage.Subscriptions) != 1 || subPage.Subscriptions[0].SubscriptionId != sub || subPage.Subscriptions[0].Topic != topic || subPage.NextAfterSubscriptionId != "" {
		t.Fatalf("wrong subscription search page: %v", subPage)
	}
	deliveryPage, err := client.SearchDeliveries(admin, deliveries)
	mustWork(t, err)
	if len(deliveryPage.Deliveries) != 1 || deliveryPage.Deliveries[0].MessageId != "target" || deliveryPage.Deliveries[0].State != "pending" || deliveryPage.NextAfterDeliveryId != "" {
		t.Fatalf("wrong delivery search page: %v", deliveryPage)
	}
	subPaging := &inboxv1.SearchSubscriptionsRequest{Namespace: operator.Namespace, PageSize: 1}
	subPage, err = client.SearchSubscriptions(admin, subPaging)
	mustWork(t, err)
	if subPage.GetNextAfterSubscriptionId() != "unmatched" {
		t.Fatalf("search lost subscription continuation: %v", subPage)
	}
	subPaging.AfterSubscriptionId = subPage.GetNextAfterSubscriptionId()
	subPage, err = client.SearchSubscriptions(admin, subPaging)
	mustWork(t, err)
	if len(subPage.GetSubscriptions()) != 1 || subPage.GetSubscriptions()[0].GetSubscriptionId() != sub || subPage.GetNextAfterSubscriptionId() != "" {
		t.Fatalf("wrong subscription continuation: %v", subPage)
	}

	deliveryPaging := &inboxv1.SearchDeliveriesRequest{Namespace: operator.Namespace, SubscriptionId: sub, State: "pending", PageSize: 1}
	first, err := client.SearchDeliveries(admin, deliveryPaging)
	mustWork(t, err)
	if len(first.GetDeliveries()) != 1 || first.GetDeliveries()[0].GetMessageId() != "before" || first.GetNextAfterDeliveryId() == "" ||
		first.GetNextAfterDeliveryId() != first.GetDeliveries()[0].GetDeliveryId() {
		t.Fatalf("search lost delivery continuation: %v", first)
	}
	deliveryPaging.AfterDeliveryId = first.GetNextAfterDeliveryId()
	last, err := client.SearchDeliveries(admin, deliveryPaging)
	mustWork(t, err)
	if len(last.GetDeliveries()) != 1 || last.GetDeliveries()[0].GetDeliveryId() != deliveryPage.GetDeliveries()[0].GetDeliveryId() || last.GetNextAfterDeliveryId() != "" {
		t.Fatalf("wrong delivery continuation: %v", last)
	}

	checkCode := func(err error, code codes.Code, message string) {
		t.Helper()
		if got := status.Convert(err); got.Code() != code || (message != "" && got.Message() != message) {
			t.Fatalf("got %v, want %v %q", err, code, message)
		}
	}
	subs.AfterSubscriptionId = "foreign"
	_, err = client.SearchSubscriptions(admin, subs)
	checkCode(err, codes.InvalidArgument, "invalid inbox cursor")
	subs.AfterSubscriptionId = ""
	subs.Namespace = "not-admitted"
	_, err = client.SearchSubscriptions(admin, subs)
	checkCode(err, codes.PermissionDenied, "")

	deliveries.State = "PENDING"
	_, err = client.SearchDeliveries(admin, deliveries)
	checkCode(err, codes.InvalidArgument, "invalid inbox argument")
	deliveries.State = "pending"
	deliveries.AfterDeliveryId = "unknown"
	_, err = client.SearchDeliveries(admin, deliveries)
	checkCode(err, codes.InvalidArgument, "invalid inbox cursor")
	deliveries.AfterDeliveryId = ""
	deliveries.Namespace = other.Namespace
	_, err = client.SearchDeliveries(admin, deliveries)
	checkCode(err, codes.NotFound, "")
}
