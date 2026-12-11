package storage

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestInboxSearchScopesAndPages(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			store := openInspectionTestStore(t, backend)
			operator := identity.Principal{Kind: identity.User, SubjectID: "operator"}
			owner := identity.Principal{Kind: identity.Workload, SubjectID: "worker"}
			membership := identity.Membership{Members: []identity.Principal{operator, owner}, Operators: []identity.Principal{operator}}
			policy, err := identity.NewNamespaces(map[string]identity.Membership{"alpha": membership, "beta": membership})
			requireInboxError(t, err, nil)
			svc, err := inbox.NewService(store, time.Minute, policy)
			requireInboxError(t, err, nil)
			alpha := identity.Actor{Namespace: "alpha", Principal: operator}
			beta := identity.Actor{Namespace: "beta", Principal: operator}
			worker := identity.Actor{Namespace: alpha.Namespace, Principal: owner}
			register := func(actor identity.Actor, id, topic string) {
				t.Helper()
				requireInboxError(t, svc.RegisterSubscription(ctx, actor, inbox.SubscribeRequest{SubscriptionID: id, Topic: topic}, owner.SubjectID), nil)
			}
			publish := func(actor identity.Actor, topic, id string) {
				t.Helper()
				requireInboxError(t, svc.Publish(ctx, actor, inbox.PublishRequest{Topic: topic, MessageID: id, Payload: []byte(id)}), nil)
			}
			claim := func(sub, messageID string) inbox.Delivery {
				t.Helper()
				delivery, found, err := svc.Claim(ctx, worker, sub)
				requireInboxError(t, err, nil)
				if !found || delivery.MessageID != messageID {
					t.Fatalf("claim returned %q, want %q", delivery.MessageID, messageID)
				}
				return delivery
			}

			topic := strings.Repeat("É", 520)
			register(beta, "foreign-only", topic)
			register(beta, "sub-49", "not-alpha-topic")
			wantSubs := make([]string, 51)
			for i := range wantSubs {
				if i == 25 {
					register(alpha, "different-case", strings.ToLower(topic))
					register(alpha, "trailing-space", topic+" ")
				}
				wantSubs[i] = fmt.Sprintf("sub-%02d", i)
				register(alpha, wantSubs[i], topic)
			}
			const subTarget = "sub-50"
			legacySubs, cursor, err := svc.ListSubscriptions(ctx, alpha, "", 0)
			requireInboxError(t, err, nil)
			if len(legacySubs) != 50 || cursor != "sub-47" || slices.ContainsFunc(legacySubs, func(row inbox.SubscriptionSummary) bool { return row.ID == subTarget }) {
				t.Fatalf("legacy subscription page: %d rows, cursor %q", len(legacySubs), cursor)
			}
			checkSubs := func(after string, size int, filter inbox.SubscriptionFilter, expected []string, next string) {
				t.Helper()
				page, cursor, err := svc.SearchSubscriptions(ctx, alpha, after, size, filter)
				requireInboxError(t, err, nil)
				if cursor != next || !slices.EqualFunc(page, expected, func(row inbox.SubscriptionSummary, id string) bool { return row.ID == id && row.TopicOmitted }) {
					t.Fatalf("subscription search after %q: %+v, cursor %q; want %v, %q", after, page, cursor, expected, next)
				}
			}
			checkSubs("", 0, inbox.SubscriptionFilter{Topic: topic}, wantSubs[:50], "sub-49")
			checkSubs("sub-49", 0, inbox.SubscriptionFilter{Topic: topic}, wantSubs[50:], "")
			checkSubs("trailing-space", 1, inbox.SubscriptionFilter{Topic: topic}, wantSubs[25:26], "sub-25")
			checkSubs("", 1, inbox.SubscriptionFilter{ID: subTarget}, []string{subTarget}, "")
			checkSubs("", 1, inbox.SubscriptionFilter{ID: subTarget, Topic: topic}, []string{subTarget}, "")
			checkSubs("", 1, inbox.SubscriptionFilter{ID: subTarget, Topic: topic + " "}, nil, "")
			checkSubs("", 1, inbox.SubscriptionFilter{ID: "SUB-50"}, nil, "")
			_, _, err = svc.SearchSubscriptions(ctx, alpha, "foreign-only", 1, inbox.SubscriptionFilter{Topic: topic})
			requireInboxError(t, err, inbox.ErrInvalidCursor)

			const recipient, jobTopic = "job-recipient", "job-topic"
			const target = "target"
			register(alpha, recipient, jobTopic)
			register(beta, recipient, jobTopic)
			register(beta, "foreign-recipient", jobTopic)
			register(alpha, "other-recipient", "other-topic")
			publish(beta, jobTopic, target)
			publish(alpha, "other-topic", "other-message")
			reject := func(id string) {
				t.Helper()
				publish(alpha, jobTopic, id)
				requireInboxError(t, svc.Reject(ctx, worker, claim(recipient, id).Lease, "fixture rejection"), nil)
			}
			acked := make([]inbox.Delivery, 51)
			for i := range acked {
				if i == 25 {
					reject("early-rejection")
				}
				id := fmt.Sprintf("ack-%02d", i)
				publish(alpha, jobTopic, id)
				acked[i] = claim(recipient, id)
				requireInboxError(t, svc.Ack(ctx, worker, acked[i].Lease), nil)
			}
			reject("late-rejection")
			publish(alpha, jobTopic, "pending-anchor")
			publish(alpha, jobTopic, target)
			legacyDeliveries, cursor, err := svc.ListDeliveries(ctx, alpha, recipient, "", 0)
			requireInboxError(t, err, nil)
			if len(legacyDeliveries) != 50 || cursor != acked[48].DeliveryID || slices.ContainsFunc(legacyDeliveries, func(row inbox.DeliverySummary) bool { return row.MessageID == target }) {
				t.Fatalf("legacy delivery page: %d rows, cursor %q", len(legacyDeliveries), cursor)
			}
			filter := inbox.DeliveryFilter{State: "acked"}
			first, cursor, err := svc.SearchDeliveries(ctx, alpha, recipient, "", 0, filter)
			requireInboxError(t, err, nil)
			if cursor != acked[49].DeliveryID || !slices.EqualFunc(first, acked[:50], func(row inbox.DeliverySummary, d inbox.Delivery) bool {
				return row.ID == d.DeliveryID && row.State == "acked"
			}) {
				t.Fatalf("first acked page: %+v; %q", first, cursor)
			}
			last, cursor, err := svc.SearchDeliveries(ctx, alpha, recipient, cursor, 0, filter)
			requireInboxError(t, err, nil)
			if len(last) != 1 || last[0].ID != acked[50].DeliveryID || last[0].State != "acked" || cursor != "" {
				t.Fatalf("final acked page: %+v; %q", last, cursor)
			}
			rejected, _, err := svc.SearchDeliveries(ctx, alpha, recipient, "", 1, inbox.DeliveryFilter{State: "rejected", MessageID: "late-rejection"})
			requireInboxError(t, err, nil)
			if len(rejected) != 1 || rejected[0].State != "rejected" {
				t.Fatalf("rejected search: %+v", rejected)
			}
			view, err := svc.GetDelivery(ctx, alpha, recipient, rejected[0].ID)
			requireInboxError(t, err, nil)
			if view.RejectionReason != "fixture rejection" {
				t.Fatalf("rejection reason = %q", view.RejectionReason)
			}
			for _, filter := range []inbox.DeliveryFilter{{MessageID: "Target"}, {MessageID: target + " "}, {MessageID: target, State: "rejected"}} {
				items, cursor, err := svc.SearchDeliveries(ctx, alpha, recipient, "", 1, filter)
				requireInboxError(t, err, nil)
				if len(items) != 0 || cursor != "" {
					t.Fatalf("inexact delivery search (%+v): %+v; %q", filter, items, cursor)
				}
			}
			findPending := func(actor identity.Actor, subscription, id string) inbox.DeliverySummary {
				t.Helper()
				items, cursor, err := svc.SearchDeliveries(ctx, actor, subscription, "", 1, inbox.DeliveryFilter{MessageID: id})
				requireInboxError(t, err, nil)
				if len(items) != 1 || items[0].MessageID != id || items[0].State != "pending" || cursor != "" {
					t.Fatalf("message %q in %s/%s: %+v; %q", id, actor.Namespace, subscription, items, cursor)
				}
				return items[0]
			}
			selected := findPending(alpha, recipient, target)
			for _, other := range []inbox.DeliverySummary{findPending(alpha, "other-recipient", "other-message"), findPending(beta, recipient, target)} {
				if other.ID == selected.ID {
					t.Fatalf("delivery leaked into another scope: %+v", other)
				}
				_, _, err = svc.SearchDeliveries(ctx, alpha, recipient, other.ID, 1, inbox.DeliveryFilter{MessageID: target})
				requireInboxError(t, err, inbox.ErrInvalidCursor)
			}
			_, _, err = svc.SearchDeliveries(ctx, alpha, "foreign-recipient", "", 1, inbox.DeliveryFilter{MessageID: target})
			requireInboxError(t, err, inbox.ErrNotFound)

			pending := inbox.DeliveryFilter{State: "pending"}
			first, cursor, err = svc.SearchDeliveries(ctx, alpha, recipient, "", 1, pending)
			requireInboxError(t, err, nil)
			if len(first) != 1 || first[0].MessageID != "pending-anchor" || cursor != first[0].ID || cursor == "" {
				t.Fatalf("first pending page: %+v; %q", first, cursor)
			}
			anchor := claim(recipient, "pending-anchor")
			if anchor.DeliveryID != cursor {
				t.Fatalf("claimed anchor %q, want %q", anchor.DeliveryID, cursor)
			}
			requireInboxError(t, svc.Ack(ctx, worker, anchor.Lease), nil)
			last, cursor, err = svc.SearchDeliveries(ctx, alpha, recipient, cursor, 1, pending)
			requireInboxError(t, err, nil)
			if len(last) != 1 || last[0] != selected || cursor != "" {
				t.Fatalf("pending page after settled anchor: %+v; %q", last, cursor)
			}
			view, err = svc.GetDelivery(ctx, alpha, recipient, selected.ID)
			requireInboxError(t, err, nil)
			if view.DeliverySummary != selected || string(view.PayloadPreview) != target {
				t.Fatalf("wrong selected delivery: %+v", view)
			}
			consumed := claim(recipient, target)
			if consumed.DeliveryID != selected.ID {
				t.Fatalf("read left wrong delivery claimable: %q, want %q", consumed.DeliveryID, selected.ID)
			}
			requireInboxError(t, svc.Ack(ctx, worker, consumed.Lease), nil)
			last, _, err = svc.SearchDeliveries(ctx, alpha, recipient, "", 1, inbox.DeliveryFilter{MessageID: target, State: "acked"})
			requireInboxError(t, err, nil)
			if len(last) != 1 || last[0].ID != selected.ID || last[0].State != "acked" {
				t.Fatalf("settlement not visible: %+v", last)
			}
		})
	}
}

func TestInboxSearchContinuesAcrossSQLiteSequenceTies(t *testing.T) {
	ctx := t.Context()
	store := openInspectionTestStore(t, "sqlite")
	actor := identity.Actor{Namespace: "ns", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
	requireInboxError(t, store.Subscribe(ctx, actor, inbox.SubscribeRequest{SubscriptionID: "sub", Topic: "topic"}), nil)
	requireInboxError(t, store.Publish(ctx, actor, inbox.PublishRequest{Topic: "topic", MessageID: "message"}), nil)
	db := store.testDB()
	// SQLite's existing schema can represent ties without a migration; insert
	// them in reverse ID order so ORDER BY the publication sequence alone fails.
	_, err := db.ExecContext(ctx, `UPDATE inbox_deliveries SET id = 'z'`)
	requireInboxError(t, err, nil)
	_, err = db.ExecContext(ctx, `INSERT INTO inbox_deliveries (id, subscription, message) SELECT 'a', subscription, message FROM inbox_deliveries`)
	requireInboxError(t, err, nil)
	filter := inbox.DeliveryFilter{MessageID: "message", State: "pending"}
	first, cursor, err := store.SearchDeliveries(ctx, actor.Namespace, "sub", "", 1, filter)
	requireInboxError(t, err, nil)
	if len(first) != 1 || first[0].ID != "a" || cursor != "a" {
		t.Fatalf("first tied page: %+v; %q", first, cursor)
	}
	last, cursor, err := store.SearchDeliveries(ctx, actor.Namespace, "sub", cursor, 1, filter)
	requireInboxError(t, err, nil)
	if len(last) != 1 || last[0].ID != "z" || cursor != "" {
		t.Fatalf("final tied page: %+v; %q", last, cursor)
	}
}
