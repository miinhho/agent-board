package storage

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestInboxExactPublicationDeliveries(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			store := openInspectionTestStore(t, backend)
			op := identity.Principal{Kind: identity.User, SubjectID: "operator"}
			publisher := identity.Principal{Kind: identity.User, SubjectID: "publisher"}
			owner := identity.Principal{Kind: identity.Workload, SubjectID: "worker"}
			membership := identity.Membership{Members: []identity.Principal{op, publisher, owner}, Operators: []identity.Principal{op}}
			policy, err := identity.NewNamespaces(map[string]identity.Membership{"alpha": membership, "beta": membership})
			requireInboxError(t, err, nil)
			svc, err := inbox.NewService(store, time.Minute, policy)
			requireInboxError(t, err, nil)
			alpha := identity.Actor{Namespace: "alpha", Principal: op}
			beta := identity.Actor{Namespace: "beta", Principal: op}
			ordinary := identity.Actor{Namespace: "alpha", Principal: publisher}
			worker := identity.Actor{Namespace: "alpha", Principal: owner}
			const topic = "jobs"
			target := inbox.PublishRequest{Topic: topic, MessageID: "target", Payload: []byte("message")}
			register := func(actor identity.Actor, id, topic string) {
				t.Helper()
				requireInboxError(t, svc.RegisterSubscription(ctx, actor, inbox.SubscribeRequest{Topic: topic, SubscriptionID: id}, owner.SubjectID), nil)
			}
			list := func(actor identity.Actor, id, after string, size int, wantErr error) ([]inbox.PublicationDeliverySummary, string) {
				t.Helper()
				items, next, err := svc.ListPublicationDeliveries(ctx, actor, id, after, size)
				requireInboxError(t, err, wantErr)
				if wantErr != nil && (len(items) != 0 || next != "") {
					t.Fatalf("publication inspection exposed data on error: %v %q", items, next)
				}
				return items, next
			}
			register(alpha, "first", topic)
			register(alpha, "second", topic)
			register(beta, "foreign", topic)
			requireInboxError(t, svc.Publish(ctx, ordinary, target), nil)
			register(alpha, "late", topic)
			requireInboxError(t, svc.Publish(ctx, ordinary, target), nil)
			requireInboxError(t, svc.Publish(ctx, alpha, target), inbox.ErrConflict)
			requireInboxError(t, svc.Publish(ctx, ordinary, inbox.PublishRequest{Topic: topic, MessageID: "elsewhere"}), nil)
			requireInboxError(t, svc.Publish(ctx, beta, target), nil)

			want := make([]inbox.PublicationDeliverySummary, 0, 2)
			for _, sub := range []string{"first", "second"} {
				delivery, found, err := svc.Claim(ctx, worker, sub)
				requireInboxError(t, err, nil)
				if !found || delivery.MessageID != target.MessageID {
					t.Fatalf("claimed %q for %s, want target publication", delivery.MessageID, sub)
				}
				state := "pending"
				if sub == "first" {
					requireInboxError(t, svc.Ack(ctx, worker, delivery.Lease), nil)
					state = "acked"
				}
				want = append(want, inbox.PublicationDeliverySummary{ID: delivery.DeliveryID, SubscriptionID: sub, State: state})
			}
			slices.SortFunc(want, func(a, b inbox.PublicationDeliverySummary) int { return strings.Compare(a.ID, b.ID) })
			first, after := list(alpha, target.MessageID, "", 1, nil)
			if !slices.Equal(first, want[:1]) || after != want[0].ID {
				t.Fatalf("first page: %v %q, want %v %q", first, after, want[:1], want[0].ID)
			}
			last, next := list(alpha, target.MessageID, after, 1, nil)
			if !slices.Equal(last, want[1:]) || next != "" {
				t.Fatalf("second page: %v %q, want %v and no cursor", last, next, want[1:])
			}
			other, _ := list(alpha, "elsewhere", "", 1, nil)
			foreign, _ := list(beta, target.MessageID, "", 1, nil)
			if len(other) != 1 || len(foreign) != 1 || foreign[0].SubscriptionID != "foreign" {
				t.Fatalf("anchor fixtures: other %v, foreign %v", other, foreign)
			}
			for _, invalid := range []string{"unknown", other[0].ID, foreign[0].ID} {
				list(alpha, target.MessageID, invalid, 1, inbox.ErrInvalidCursor)
			}
			list(ordinary, target.MessageID, "", 1, inbox.ErrPermissionDenied)
			list(ordinary, "unknown", "bad", 101, inbox.ErrPermissionDenied)
			list(alpha, "TARGET", "", 1, inbox.ErrPublicationNotFound)
			list(alpha, "target ", "", 1, inbox.ErrPublicationNotFound)
			list(alpha, target.MessageID, "", 101, inbox.ErrInvalidArgument)
			list(beta, "elsewhere", "", 1, inbox.ErrPublicationNotFound)

			zero := inbox.PublishRequest{Topic: "empty", MessageID: "zero"}
			requireInboxError(t, svc.Publish(ctx, ordinary, zero), nil)
			register(alpha, "after-empty", zero.Topic)
			requireInboxError(t, svc.Publish(ctx, ordinary, zero), nil)
			if rows, next := list(alpha, zero.MessageID, "", 0, nil); len(rows) != 0 || next != "" {
				t.Fatalf("zero-recipient publication gained rows on replay: %v %q", rows, next)
			}
			list(alpha, zero.MessageID, want[0].ID, 1, inbox.ErrInvalidCursor)

			// Old stores may contain subscription IDs from before the RPC input bound.
			legacyID := strings.Repeat("é", inbox.MaxSubscriptionIDBytes/2+1)
			requireInboxError(t, store.Subscribe(ctx, worker, inbox.SubscribeRequest{Topic: "legacy", SubscriptionID: legacyID}), nil)
			requireInboxError(t, svc.Publish(ctx, ordinary, inbox.PublishRequest{Topic: "legacy", MessageID: "legacy"}), nil)
			if rows, next := list(alpha, "legacy", "", 1, nil); len(rows) != 1 || !rows[0].SubscriptionIDOmitted || rows[0].SubscriptionID != "" || next != "" {
				t.Fatalf("unexpected oversized recipient summary: %v %q", rows, next)
			}
		})
	}
}
