package storage

import (
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func testInboxRoutesAndAuthorizes(t *testing.T, s *inbox.Service) {
	t.Helper()
	ctx := t.Context()
	consumer := identity.Actor{Namespace: "alpha", Principal: identity.Principal{SubjectID: "execution", Kind: identity.Workload}}
	publisher := identity.Actor{Namespace: consumer.Namespace, Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	otherWorkload := identity.Actor{Namespace: consumer.Namespace, Principal: identity.Principal{SubjectID: "other", Kind: identity.Workload}}
	otherConsumer, otherPublisher := consumer, publisher
	otherConsumer.Namespace, otherPublisher.Namespace = "beta", "beta"
	userWithSameName := consumer
	userWithSameName.Kind = identity.User
	sub := inbox.SubscribeRequest{Topic: "signals", SubscriptionID: "execution"}
	req := inbox.PublishRequest{
		Topic:     "signals",
		MessageID: "same-id",
		Payload:   []byte(`{"namespace":"beta","publisher":"execution"}`),
	}

	requireInboxError(t, s.Subscribe(ctx, userWithSameName, sub), inbox.ErrPermissionDenied)
	requireInboxError(t, s.Publish(ctx, identity.Actor{}, req), inbox.ErrPermissionDenied)
	requireInboxError(t, s.Subscribe(ctx, consumer, sub), nil)
	requireInboxError(t, s.Subscribe(ctx, consumer, sub), nil)
	requireInboxError(t, s.Subscribe(ctx, otherWorkload, sub), inbox.ErrPermissionDenied)
	requireInboxError(t, s.Subscribe(ctx, consumer, inbox.SubscribeRequest{Topic: "wrong-topic", SubscriptionID: sub.SubscriptionID}), inbox.ErrConflict)
	requireInboxError(t, s.Subscribe(ctx, otherConsumer, sub), nil)
	requireInboxError(t, s.Subscribe(ctx, consumer, inbox.SubscribeRequest{Topic: "wrong-topic", SubscriptionID: "unrelated"}), nil)
	requireInboxError(t, s.Subscribe(ctx, consumer, inbox.SubscribeRequest{Topic: req.Topic, SubscriptionID: "second"}), nil)
	requireInboxError(t, s.Publish(ctx, publisher, req), nil)
	requireInboxError(t, s.Subscribe(ctx, consumer, inbox.SubscribeRequest{Topic: req.Topic, SubscriptionID: "late"}), nil)
	requireInboxError(t, s.Publish(ctx, publisher, req), nil)
	requireInboxError(t, s.Publish(ctx, otherWorkload, req), inbox.ErrConflict)
	publisherAsWorkload := publisher
	publisherAsWorkload.Kind = identity.Workload
	requireInboxError(t, s.Publish(ctx, publisherAsWorkload, req), inbox.ErrConflict)
	requireInboxError(t, s.Publish(ctx, publisher, inbox.PublishRequest{Topic: req.Topic, MessageID: req.MessageID, Payload: []byte("changed")}), inbox.ErrConflict)
	requireInboxError(t, s.Publish(ctx, publisher, inbox.PublishRequest{Topic: "wrong-topic", MessageID: req.MessageID, Payload: req.Payload}), inbox.ErrConflict)

	_, _, err := s.Claim(ctx, userWithSameName, sub.SubscriptionID)
	requireInboxError(t, err, inbox.ErrPermissionDenied)
	_, _, err = s.Claim(ctx, otherWorkload, sub.SubscriptionID)
	requireInboxError(t, err, inbox.ErrPermissionDenied)
	_, _, err = s.Claim(ctx, otherConsumer, "second")
	requireInboxError(t, err, inbox.ErrNotFound)
	assertNoInboxDelivery(t, s, otherConsumer, sub.SubscriptionID)
	assertNoInboxDelivery(t, s, consumer, "late")
	assertNoInboxDelivery(t, s, consumer, "unrelated")

	otherReq := req
	otherReq.Payload = []byte("different body, same publisher and message key")
	requireInboxError(t, s.Publish(ctx, otherPublisher, otherReq), nil)
	requireInboxError(t, s.Publish(ctx, otherPublisher, otherReq), nil)
	requireInboxError(t, s.Publish(ctx, otherPublisher, req), inbox.ErrConflict)
	requireInboxError(t, s.Publish(ctx, publisher, otherReq), inbox.ErrConflict)

	d := claimTestDelivery(t, s, consumer, sub.SubscriptionID)
	if d.Publisher != publisher.Principal || d.MessageID != req.MessageID || !bytes.Equal(d.Payload, req.Payload) {
		t.Fatalf("claim did not preserve the original publication: %+v", d)
	}
	second := claimTestDelivery(t, s, consumer, "second")
	if second.MessageID != d.MessageID || second.DeliveryID == d.DeliveryID {
		t.Fatalf("fan-out did not create distinct deliveries of one message: %+v and %+v", d, second)
	}
	other := claimTestDelivery(t, s, otherConsumer, sub.SubscriptionID)
	if other.Publisher != d.Publisher || other.MessageID != req.MessageID ||
		other.DeliveryID == d.DeliveryID || !bytes.Equal(other.Payload, otherReq.Payload) {
		t.Fatalf("claim did not return the independent publication: %+v", other)
	}

	wrongSubscription := d.Lease
	wrongSubscription.SubscriptionID = "second"
	requireInboxError(t, s.Ack(ctx, consumer, wrongSubscription), inbox.ErrStaleLease)
	requireInboxError(t, s.Ack(ctx, otherConsumer, d.Lease), inbox.ErrPermissionDenied)
	requireInboxError(t, s.Reject(ctx, consumer, other.Lease, "wrong namespace"), inbox.ErrPermissionDenied)
	forged := d.Lease
	forged.Namespace = otherConsumer.Namespace
	requireInboxError(t, s.Ack(ctx, consumer, forged), inbox.ErrPermissionDenied)
	requireInboxError(t, s.Reject(ctx, otherConsumer, forged, "foreign delivery"), inbox.ErrStaleLease)
	requireInboxError(t, s.Ack(ctx, userWithSameName, d.Lease), inbox.ErrPermissionDenied)
	requireInboxError(t, s.Reject(ctx, otherWorkload, d.Lease, "not the owner"), inbox.ErrPermissionDenied)
	requireInboxError(t, s.Ack(ctx, consumer, d.Lease), nil)
	requireInboxError(t, s.Ack(ctx, consumer, second.Lease), nil)
	assertNoInboxDelivery(t, s, consumer, sub.SubscriptionID)

	requireInboxError(t, s.Reject(ctx, otherConsumer, other.Lease, "settled in origin"), nil)
	assertNoInboxDelivery(t, s, otherConsumer, sub.SubscriptionID)
}

func TestInboxReopenPreservesSubscriptionsMessagesAndLeases(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "durable # inbox.sqlite")
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "topic", SubscriptionID: "subscription"}
	s, store := openTestInbox(t, path, time.Second, clock)
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	for _, message := range []string{"ack", "reject", "held", "confirm", "queued"} {
		requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: message, Payload: []byte(message)}), nil)
	}
	ack := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	requireInboxError(t, s.Ack(ctx, actor, ack.Lease), nil)
	reject := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	requireInboxError(t, s.Reject(ctx, actor, reject.Lease, "invalid event"), nil)
	held := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	confirm := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	if ack.MessageID != "ack" || reject.MessageID != "reject" || held.MessageID != "held" || confirm.MessageID != "confirm" {
		t.Fatalf("unexpected claim order before reopening: %q, %q, %q, %q", ack.MessageID, reject.MessageID, held.MessageID, confirm.MessageID)
	}
	requireInboxError(t, store.Close(), nil)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("expected the database at its configured file path: %v", err)
	}

	s, _ = openTestInbox(t, path, 2*time.Second, clock)
	requireInboxError(t, s.Ack(ctx, actor, confirm.Lease), nil)
	requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "ack", Payload: []byte("ack")}), nil)
	requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "ack", Payload: []byte("changed")}), inbox.ErrConflict)
	queued := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	if queued.MessageID != "queued" || string(queued.Payload) != "queued" {
		t.Fatalf("expected only the unclaimed delivery immediately after reopen: %+v", queued)
	}
	requireInboxError(t, s.Ack(ctx, actor, queued.Lease), nil)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
	requireInboxError(t, s.Ack(ctx, actor, ack.Lease), inbox.ErrStaleLease)
	requireInboxError(t, s.Reject(ctx, actor, reject.Lease, "retry"), inbox.ErrStaleLease)

	now = now.Add(time.Second)
	extended := held.Lease
	extended.ExpiresAt = now.Add(time.Hour)
	requireInboxError(t, s.Ack(ctx, actor, extended), inbox.ErrStaleLease)
	redelivery := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	if redelivery.DeliveryID != held.DeliveryID || redelivery.MessageID != "held" || redelivery.Token == held.Token ||
		redelivery.Publisher != actor.Principal || string(redelivery.Payload) != "held" || !redelivery.ExpiresAt.Equal(now.Add(2*time.Second)) {
		t.Fatalf("expected the original delivery and a fresh lease after its persisted expiry: %+v", redelivery)
	}
	requireInboxError(t, s.Reject(ctx, actor, held.Lease, "old token"), inbox.ErrStaleLease)
	requireInboxError(t, s.Ack(ctx, actor, redelivery.Lease), nil)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
}

func TestInboxExpiredTokenStaysStaleAfterClockRollback(t *testing.T) {
	for _, kind := range []string{"ack", "reject"} {
		t.Run(kind, func(t *testing.T) {
			ctx := t.Context()
			path := filepath.Join(t.TempDir(), "events.sqlite")
			now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
			clock := func() time.Time { return now }
			s, store := openTestInbox(t, path, time.Second, clock)
			actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
			sub := inbox.SubscribeRequest{Topic: "topic", SubscriptionID: "subscription"}
			requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
			requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "message"}), nil)
			old := claimTestDelivery(t, s, actor, sub.SubscriptionID)

			now = old.ExpiresAt
			if kind == "ack" {
				requireInboxError(t, s.Ack(ctx, actor, old.Lease), inbox.ErrStaleLease)
			} else {
				requireInboxError(t, s.Reject(ctx, actor, old.Lease, "expired"), inbox.ErrStaleLease)
			}
			requireInboxError(t, store.Close(), nil)

			now = now.Add(-time.Millisecond)
			s, _ = openTestInbox(t, path, time.Second, clock)
			requireInboxError(t, s.Ack(ctx, actor, old.Lease), inbox.ErrStaleLease)
			requireInboxError(t, s.Reject(ctx, actor, old.Lease, "retry"), inbox.ErrStaleLease)
			fresh := claimTestDelivery(t, s, actor, sub.SubscriptionID)
			if fresh.DeliveryID != old.DeliveryID || fresh.Token == old.Token {
				t.Fatalf("expected the original delivery under a fresh lease: %+v", fresh)
			}
			requireInboxError(t, s.Ack(ctx, actor, fresh.Lease), nil)
		})
	}
}

func TestInboxClaimRechecksExpiryAfterProbe(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, time.January, 1, 0, 0, 0, 123456789, time.UTC)
	s, store := openTestInbox(t, filepath.Join(t.TempDir(), "events.sqlite"), time.Second, func() time.Time { return now })
	actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "topic", SubscriptionID: "subscription"}
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "message"}), nil)
	held := claimTestDelivery(t, s, actor, sub.SubscriptionID)

	// The probe sees expiry at equality, but the locked claim sees time roll back.
	now = held.ExpiresAt
	store.now = func() time.Time {
		at := now
		now = held.ExpiresAt.Add(-time.Nanosecond)
		return at
	}
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)

	// The original token is still valid; an advisory probe must not revoke it.
	store.now = func() time.Time { return now }
	requireInboxError(t, s.Ack(ctx, actor, held.Lease), nil)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
}

func TestInboxLongLeaseDoesNotExpireEarly(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	s, _ := openTestInbox(t, filepath.Join(t.TempDir(), "events.sqlite"), math.MaxInt64, func() time.Time { return now })
	actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "topic", SubscriptionID: "subscription"}
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "message"}), nil)
	d := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	expiry := now.Add(math.MaxInt64)
	if !d.ExpiresAt.Equal(expiry) {
		t.Fatalf("maximum lease expires at %v, want %v", d.ExpiresAt, expiry)
	}
	now = expiry.Add(-time.Nanosecond)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
	now = expiry
	fresh := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	if fresh.DeliveryID != d.DeliveryID || fresh.MessageID != d.MessageID || fresh.Token == "" || fresh.Token == d.Token {
		t.Fatalf("expected redelivery of the original message under a new token: %+v", fresh)
	}
	requireInboxError(t, s.Ack(ctx, actor, d.Lease), inbox.ErrStaleLease)
	requireInboxError(t, s.Ack(ctx, actor, fresh.Lease), nil)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
}

func testInboxConcurrentPublishAndClaim(t *testing.T, ctx context.Context, first, second *inbox.Service) {
	t.Helper()
	instances := []*inbox.Service{first, second}
	actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "topic", SubscriptionID: "subscription"}
	requireInboxError(t, instances[0].Subscribe(ctx, actor, sub), nil)
	req := inbox.PublishRequest{Topic: sub.Topic, MessageID: "only-message"}
	startPublish := make(chan struct{})
	published := make(chan error, len(instances))
	for _, s := range instances {
		go func() {
			<-startPublish
			published <- s.Publish(ctx, actor, req)
		}()
	}
	close(startPublish)
	for range instances {
		requireInboxError(t, <-published, nil)
	}

	type result struct {
		d   inbox.Delivery
		ok  bool
		err error
	}
	startClaim := make(chan struct{})
	claimed := make(chan result, len(instances))
	for _, s := range instances {
		go func() {
			<-startClaim
			d, ok, err := s.Claim(ctx, actor, sub.SubscriptionID)
			claimed <- result{d, ok, err}
		}()
	}
	close(startClaim)
	count := 0
	var lease inbox.Lease
	for range instances {
		r := <-claimed
		requireInboxError(t, r.err, nil)
		if r.ok {
			if r.d.Namespace != actor.Namespace || r.d.MessageID != req.MessageID || r.d.Publisher != actor.Principal {
				t.Fatalf("unexpected claimed message: %+v", r.d)
			}
			count++
			lease = r.d.Lease
		}
	}
	if count != 1 {
		t.Fatalf("concurrent claims yielded %d leases, want one", count)
	}
	requireInboxError(t, instances[1].Ack(ctx, actor, lease), nil)
	assertNoInboxDelivery(t, instances[0], actor, sub.SubscriptionID)
}

func openTestInbox(t *testing.T, path string, duration time.Duration, clock func() time.Time) (*inbox.Service, *SQLiteStore) {
	t.Helper()
	store, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	store.now = clock
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	s, err := inbox.NewService(store, duration, identity.Namespaces{})
	if err != nil {
		t.Fatal(err)
	}
	return s, store
}

func claimTestDelivery(t *testing.T, s *inbox.Service, actor identity.Actor, sub string) inbox.Delivery {
	t.Helper()
	d, ok, err := s.Claim(t.Context(), actor, sub)
	if err != nil || !ok {
		t.Fatalf("claim %q: got ok=%v, err=%v", sub, ok, err)
	}
	if d.Namespace != actor.Namespace {
		t.Fatalf("claim %q: got lease in %q, want %q", sub, d.Namespace, actor.Namespace)
	}
	return d
}

func assertNoInboxDelivery(t *testing.T, s *inbox.Service, actor identity.Actor, sub string) {
	t.Helper()
	if d, ok, err := s.Claim(t.Context(), actor, sub); ok || err != nil {
		t.Fatalf("claim %q: got delivery=%+v, ok=%v, err=%v; want no delivery", sub, d, ok, err)
	}
}

func requireInboxError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got error %v; want %v", got, want)
	}
}

// Check that an already-canceled call cannot claim a lease or consume a message.
func TestInboxCanceledClaimDoesNotLease(t *testing.T) {
	s, _ := openTestInbox(t, filepath.Join(t.TempDir(), "events.sqlite"), time.Minute, time.Now)
	actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "topic", SubscriptionID: "subscription"}
	requireInboxError(t, s.Subscribe(t.Context(), actor, sub), nil)
	requireInboxError(t, s.Publish(t.Context(), actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "message"}), nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := s.Claim(ctx, actor, sub.SubscriptionID)
	requireInboxError(t, err, context.Canceled)
	claimTestDelivery(t, s, actor, sub.SubscriptionID)
}
