package app

import (
	"context"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"slices"
	"strings"
	"testing"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestInboxPublicationReceiptsAcrossRestart(t *testing.T) {
	const alpha, beta = "alpha", "beta"
	op := identity.Actor{Namespace: alpha, Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
	otherOp := op
	otherOp.Namespace = beta
	worker := identity.Actor{Namespace: alpha, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	otherWorker := worker
	otherWorker.Namespace = beta
	publisher := identity.Actor{Namespace: alpha, Principal: identity.Principal{Kind: identity.User, SubjectID: "publisher"}}
	opToken, workerToken, publishToken := strings.Repeat("o", 32), strings.Repeat("w", 32), strings.Repeat("p", 32)
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Inbox: &inboxSettings{}},
		[]fixtureCredential{{opToken, op}, {workerToken, worker}, {publishToken, publisher}}, op, otherOp)
	fixtureMember(&cfg, otherWorker)
	const topic, message = "jobs", "target"
	request := &inboxv1.PublishRequest{Namespace: alpha, Topic: topic, MessageId: message, Payload: []byte("input")}
	zero := &inboxv1.PublishRequest{Namespace: alpha, Topic: "empty", MessageId: "zero"}
	firstSub := &inboxv1.RegisterSubscriptionRequest{Namespace: alpha, Topic: topic, SubscriptionId: "first", WorkloadId: worker.SubjectID}
	var expected []*inboxv1.PublicationDeliverySummary
	if !t.Run("commit-and-drop-replies", func(t *testing.T) {
		role := startRole(t, Inbox, cfg)
		client := inboxv1.NewInboxServiceClient(testConnection(t, role))
		dropped, err := dialService(role.listener.Addr().String(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, request, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if err := invoke(ctx, method, request, reply, conn, opts...); err != nil {
				return err
			}
			return status.Error(codes.Unavailable, "discarded committed Inbox reply")
		}))
		mustWork(t, err)
		t.Cleanup(func() { mustWork(t, dropped.Close()) })
		dropClient := inboxv1.NewInboxServiceClient(dropped)
		admin := rpcauth.Outgoing(t.Context(), opToken)
		publish := rpcauth.Outgoing(t.Context(), publishToken)
		consume := rpcauth.Outgoing(t.Context(), workerToken)
		if reply, err := dropClient.RegisterSubscription(admin, firstSub); reply != nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("registration response was not dropped: %v %v", reply, err)
		}
		reg, err := client.RegisterSubscription(admin, &inboxv1.RegisterSubscriptionRequest{
			Namespace: alpha, Topic: topic, SubscriptionId: "second", WorkloadId: worker.SubjectID,
		})
		mustWork(t, err)
		if !proto.Equal(reg.GetReceipt(), &inboxv1.SubscriptionReceipt{SubscriptionId: "second"}) {
			t.Fatalf("registration receipt = %v", reg.GetReceipt())
		}
		if reply, err := dropClient.Publish(publish, request); reply != nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("publication response was not dropped: %v %v", reply, err)
		}
		for _, sub := range []string{"first", "second"} {
			claim, err := client.Claim(consume, &inboxv1.ClaimRequest{Namespace: alpha, SubscriptionId: sub})
			mustWork(t, err)
			if claim.GetDelivery().GetMessageId() != message || claim.GetDelivery().GetLease().GetDeliveryId() == "" {
				t.Fatalf("confirmed recipients did not exist after dropped reply: %v", claim)
			}
			state := "pending"
			if sub == "first" {
				_, err := client.Ack(consume, &inboxv1.AckRequest{Namespace: alpha, Lease: claim.GetDelivery().GetLease()})
				mustWork(t, err)
				state = "acked"
			}
			expected = append(expected, &inboxv1.PublicationDeliverySummary{DeliveryId: claim.GetDelivery().GetLease().GetDeliveryId(), SubscriptionId: sub, State: state})
		}
		slices.SortFunc(expected, func(a, b *inboxv1.PublicationDeliverySummary) int {
			return strings.Compare(a.GetDeliveryId(), b.GetDeliveryId())
		})
		reply, err := client.Publish(publish, zero)
		mustWork(t, err)
		if !proto.Equal(reply.GetReceipt(), &inboxv1.PublicationReceipt{MessageId: zero.MessageId}) {
			t.Fatalf("zero-recipient publication receipt = %v", reply.GetReceipt())
		}
	}) {
		return
	}

	t.Run("restart-and-replay", func(t *testing.T) {
		client := inboxv1.NewInboxServiceClient(testConnection(t, startRole(t, Inbox, cfg)))
		admin := rpcauth.Outgoing(t.Context(), opToken)
		publish := rpcauth.Outgoing(t.Context(), publishToken)
		register := func(namespace, id, topic string) {
			t.Helper()
			_, err := client.RegisterSubscription(admin, &inboxv1.RegisterSubscriptionRequest{Namespace: namespace, Topic: topic, SubscriptionId: id, WorkloadId: worker.SubjectID})
			mustWork(t, err)
		}
		checkCode := func(err error, code codes.Code) {
			t.Helper()
			if status.Code(err) != code {
				t.Fatalf("got %v, want code %v", err, code)
			}
		}
		list := func(ctx context.Context, namespace, id, after string, size int32, code codes.Code) *inboxv1.ListPublicationDeliveriesResponse {
			t.Helper()
			page, err := client.ListPublicationDeliveries(ctx, &inboxv1.ListPublicationDeliveriesRequest{
				Namespace: namespace, MessageId: id, AfterDeliveryId: after, PageSize: size,
			})
			checkCode(err, code)
			if code != codes.OK && page != nil {
				t.Fatalf("inspection exposed a page on error: %v", page)
			}
			return page
		}
		register(alpha, "late", topic)
		register(alpha, "late-empty", zero.Topic)
		register(beta, "foreign", topic)
		reg, err := client.RegisterSubscription(admin, firstSub)
		mustWork(t, err)
		if !proto.Equal(reg.GetReceipt(), &inboxv1.SubscriptionReceipt{SubscriptionId: firstSub.SubscriptionId}) {
			t.Fatalf("registration replay receipt = %v", reg.GetReceipt())
		}
		changedSub := proto.CloneOf(firstSub)
		changedSub.Topic = zero.Topic
		if reply, err := client.RegisterSubscription(admin, changedSub); reply != nil || status.Code(err) != codes.AlreadyExists {
			t.Fatalf("conflicting subscription returned a receipt: %v %v", reply, err)
		}
		for _, write := range []*inboxv1.PublishRequest{request, zero} {
			reply, err := client.Publish(publish, write)
			mustWork(t, err)
			if !proto.Equal(reply.GetReceipt(), &inboxv1.PublicationReceipt{MessageId: write.MessageId}) {
				t.Fatalf("publication replay receipt = %v", reply.GetReceipt())
			}
		}
		if reply, err := client.Publish(admin, request); reply != nil || status.Code(err) != codes.AlreadyExists {
			t.Fatalf("different publisher received a receipt: %v %v", reply, err)
		}
		changed := proto.CloneOf(request)
		changed.Payload = []byte("different content")
		if reply, err := client.Publish(publish, changed); reply != nil || status.Code(err) != codes.AlreadyExists {
			t.Fatalf("conflicting payload received a receipt: %v %v", reply, err)
		}
		other := proto.CloneOf(request)
		other.MessageId = "other"
		_, err = client.Publish(publish, other)
		mustWork(t, err)
		foreign := proto.CloneOf(request)
		foreign.Namespace = beta
		_, err = client.Publish(admin, foreign)
		mustWork(t, err)

		first := list(admin, alpha, message, "", 1, codes.OK)
		if got := first.GetDeliveries(); len(got) != 1 || !proto.Equal(got[0], expected[0]) || first.GetNextAfterDeliveryId() != expected[0].DeliveryId {
			t.Fatalf("first exact recipient page = %v, want %v and continuation", first, expected[0])
		}
		second := list(admin, alpha, message, first.GetNextAfterDeliveryId(), 1, codes.OK)
		if got := second.GetDeliveries(); len(got) != 1 || !proto.Equal(got[0], expected[1]) || second.GetNextAfterDeliveryId() != "" {
			t.Fatalf("second exact recipient page = %v, want %v and no continuation", second, expected[1])
		}
		for _, page := range []*inboxv1.ListPublicationDeliveriesResponse{
			list(admin, alpha, other.MessageId, "", 1, codes.OK),
			list(admin, beta, message, "", 1, codes.OK),
		} {
			if len(page.GetDeliveries()) != 1 {
				t.Fatalf("missing foreign anchor fixture: %v", page)
			}
			list(admin, alpha, message, page.GetDeliveries()[0].GetDeliveryId(), 1, codes.InvalidArgument)
		}
		if page := list(admin, alpha, zero.MessageId, "", 1, codes.OK); len(page.GetDeliveries()) != 0 || page.GetNextAfterDeliveryId() != "" {
			t.Fatalf("late subscriber received originally empty publication: %v", page)
		}
		list(admin, alpha, "unknown", "", 1, codes.NotFound)
		list(admin, beta, zero.MessageId, "", 1, codes.NotFound)
		list(admin, "unadmitted", message, "", 1, codes.PermissionDenied)
		list(publish, alpha, message, "", 1, codes.PermissionDenied)
		list(publish, alpha, "unknown", "", 1, codes.PermissionDenied)
		list(t.Context(), alpha, message, "", 1, codes.Unauthenticated)
	})
}
