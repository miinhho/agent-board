package grpctransport_test

import (
	"bytes"
	"strings"
	"testing"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInboxInspectionRequiresNamespaceOperator(t *testing.T) {
	op := identity.Actor{Namespace: "alpha", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	worker := identity.Actor{Namespace: op.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	ordinary := identity.Actor{Namespace: op.Namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "publisher"}}
	spare := identity.Actor{Namespace: op.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "spare"}}
	other := op
	other.Namespace = "beta"
	const subscription, topic = "pending-jobs", "new-jobs"
	opToken, workerToken, userToken := strings.Repeat("o", 32), strings.Repeat("w", 32), strings.Repeat("p", 32)
	fixture := inboxRPCFixture(t, map[string]identity.Membership{
		op.Namespace:    {Members: []identity.Principal{op.Principal, worker.Principal, ordinary.Principal, spare.Principal}, Operators: []identity.Principal{op.Principal}},
		other.Namespace: {Members: []identity.Principal{other.Principal}, Operators: []identity.Principal{other.Principal}},
	}, auth.Credential{Token: opToken, Principal: op.Principal}, auth.Credential{Token: workerToken, Principal: worker.Principal},
		auth.Credential{Token: userToken, Principal: ordinary.Principal})
	client := inboxv1.NewInboxServiceClient(fixture(t)())
	admin := rpcauth.Outgoing(t.Context(), opToken)
	consumer := rpcauth.Outgoing(t.Context(), workerToken)
	publisher := rpcauth.Outgoing(t.Context(), userToken)
	request := &inboxv1.RegisterSubscriptionRequest{Namespace: op.Namespace, Topic: topic, SubscriptionId: subscription, WorkloadId: worker.SubjectID}
	if _, err := client.RegisterSubscription(publisher, request); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("namespace member could assign a workload: %v", err)
	}
	_, err := client.RegisterSubscription(admin, request)
	mustWork(t, err)
	request.WorkloadId = spare.SubjectID
	if _, err := client.RegisterSubscription(admin, request); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("existing subscription could be reassigned: %v", err)
	}
	request.Namespace = other.Namespace
	request.WorkloadId = worker.SubjectID
	if _, err := client.RegisterSubscription(admin, request); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unadmitted workload assigned across namespaces: %v", err)
	}
	_, err = client.Publish(publisher, &inboxv1.PublishRequest{Namespace: op.Namespace, Topic: topic, MessageId: "job-1", Payload: []byte{0, 255, 128}})
	mustWork(t, err)
	list := &inboxv1.ListDeliveriesRequest{Namespace: op.Namespace, SubscriptionId: subscription, PageSize: 1}
	if _, err := client.ListDeliveries(publisher, list); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("ordinary publisher could inspect deliveries: %v", err)
	}
	if _, err := client.ListDeliveries(consumer, list); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("workload gained operator inspection: %v", err)
	}
	page, err := client.ListDeliveries(admin, list)
	mustWork(t, err)
	if len(page.Deliveries) != 1 || page.Deliveries[0].State != "pending" || page.Deliveries[0].PublisherSubjectId != ordinary.SubjectID {
		t.Fatalf("wrong pending message or publisher: %v", page)
	}
	lookup := &inboxv1.GetDeliveryRequest{Namespace: op.Namespace, SubscriptionId: subscription, DeliveryId: page.Deliveries[0].DeliveryId}
	view, err := client.GetDelivery(admin, lookup)
	mustWork(t, err)
	if !bytes.Equal(view.PayloadPreview, []byte{0, 255, 128}) || view.PayloadTruncated {
		t.Fatalf("inspection changed binary data: %v", view)
	}
	lookup.Namespace = other.Namespace
	if _, err := client.GetDelivery(admin, lookup); status.Code(err) != codes.NotFound {
		t.Fatalf("operator in another namespace found a foreign delivery: %v", err)
	}
	claim := &inboxv1.ClaimRequest{Namespace: op.Namespace, SubscriptionId: subscription}
	if _, err := client.Claim(admin, claim); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("operator could consume the workload's delivery: %v", err)
	}
	result, err := client.Claim(consumer, claim)
	mustWork(t, err)
	if result.GetDelivery().GetLease().GetDeliveryId() != lookup.DeliveryId {
		t.Fatalf("inspection did not leave the selected delivery claimable: %v", result)
	}
}
