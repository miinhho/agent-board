package inbox

import (
	"bytes"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestInboxServer(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			t.Run("routing", func(t *testing.T) {
				store := openInboxServer(t, driver, dbtest.DSN(t, driver))
				testInboxRoutesAndAuthorizes(t, inboxServerService(t, store, time.Minute))
			})
			t.Run("competing", func(t *testing.T) { testCompetingInboxServers(t, driver) })
			t.Run("reopen", func(t *testing.T) { testReopenInboxServer(t, driver) })
			t.Run("rollback", func(t *testing.T) { testInboxServerRollback(t, driver) })
		})
	}
}

func openInboxServer(t *testing.T, driver, dsn string) *ServerStore {
	t.Helper()
	store, err := OpenServerStore(t.Context(), driver, dsn)
	requireInboxError(t, err, nil)
	t.Cleanup(func() { requireInboxError(t, store.Close(), nil) })
	return store
}

func inboxServerService(t *testing.T, store *ServerStore, lease time.Duration) *Service {
	t.Helper()
	s, err := NewService(store, lease)
	requireInboxError(t, err, nil)
	return s
}

func testCompetingInboxServers(t *testing.T, driver string) {
	ctx := t.Context()
	dsn := dbtest.DSN(t, driver)
	type opening struct {
		store *ServerStore
		err   error
	}
	opened := make(chan opening, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			store, err := OpenServerStore(ctx, driver, dsn)
			opened <- opening{store, err}
		}()
	}
	close(start)
	var stores [2]*ServerStore
	for i := range stores {
		r := <-opened
		if r.err != nil {
			t.Error(r.err)
			continue
		}
		t.Cleanup(func() { requireInboxError(t, r.store.Close(), nil) })
		stores[i] = r.store
	}
	if t.Failed() {
		return
	}
	first, second := inboxServerService(t, stores[0], time.Minute), inboxServerService(t, stores[1], time.Minute)
	testInboxConcurrentPublishAndClaim(t, ctx, first, second)

	actor := identity.Principal{TenantID: "settlement", SubjectID: "owner", Kind: identity.Workload}
	sub := SubscribeRequest{Topic: "signals", SubscriptionID: "worker"}
	requireInboxError(t, first.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, first.Publish(ctx, actor, PublishRequest{Topic: sub.Topic, MessageID: "stale"}), nil)
	old := claimTestDelivery(t, inboxServerService(t, stores[0], time.Nanosecond), actor, sub.SubscriptionID)
	// Expiry comes from storage, even if the old claimant extends its receipt.
	old.ExpiresAt = old.ExpiresAt.Add(time.Hour)
	settled := make(chan error, 1)
	go func() { settled <- first.Reject(ctx, actor, old.Lease, "obsolete") }()
	fresh := claimTestDelivery(t, second, actor, sub.SubscriptionID)
	requireInboxError(t, <-settled, ErrStaleLease)
	if fresh.DeliveryID != old.DeliveryID || fresh.Token == old.Token {
		t.Fatalf("reclaim: old=%+v fresh=%+v", old.Lease, fresh.Lease)
	}
	requireInboxError(t, first.Ack(ctx, actor, old.Lease), ErrStaleLease)
	go func() { settled <- first.Ack(ctx, actor, fresh.Lease) }()
	reject := second.Reject(ctx, actor, fresh.Lease, "invalid")
	ack := <-settled
	if ack == nil {
		requireInboxError(t, reject, ErrStaleLease)
	} else {
		requireInboxError(t, ack, ErrStaleLease)
		requireInboxError(t, reject, nil)
	}
	assertNoInboxDelivery(t, second, actor, sub.SubscriptionID)
}

func testReopenInboxServer(t *testing.T, driver string) {
	ctx := t.Context()
	dsn := dbtest.DSN(t, driver)
	store := openInboxServer(t, driver, dsn)
	s := inboxServerService(t, store, math.MaxInt64)
	long := strings.Repeat("識", 2000) + "\x00"
	actor := identity.Principal{TenantID: long + "tenant", SubjectID: long + "owner", Kind: identity.Workload}
	publisher := identity.Principal{TenantID: actor.TenantID, SubjectID: long + "user", Kind: identity.User}
	sub := SubscribeRequest{Topic: long + "topic ", SubscriptionID: long + "sink"}
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	other := actor
	other.TenantID += "\x00"
	_, _, err := s.Claim(ctx, other, sub.SubscriptionID)
	requireInboxError(t, err, ErrNotFound)
	_, _, err = s.Claim(ctx, actor, sub.SubscriptionID+"\x00")
	requireInboxError(t, err, ErrNotFound)
	other = actor
	other.SubjectID += "\x00"
	_, _, err = s.Claim(ctx, other, sub.SubscriptionID)
	requireInboxError(t, err, ErrPermissionDenied)
	requireInboxError(t, s.Subscribe(ctx, actor, SubscribeRequest{
		SubscriptionID: sub.SubscriptionID, Topic: strings.TrimSuffix(sub.Topic, " "),
	}), ErrConflict)
	payload := []byte{0, 0xfe, 0xff, 0, 1}
	for i, id := range []string{"A", "a", "A ", long + "id"} {
		pub := PublishRequest{Topic: sub.Topic, MessageID: id, Payload: payload, PublisherTraceparent: firstPublisherTraceparent}
		if i == 3 {
			pub.PublisherTraceparent = ""
		}
		requireInboxError(t, s.Publish(ctx, publisher, pub), nil)
		pub.PublisherTraceparent = secondPublisherTraceparent
		requireInboxError(t, s.Publish(ctx, publisher, pub), nil)
	}
	claim := func(wantID, wantTrace string) Delivery {
		t.Helper()
		d := claimTestDelivery(t, s, actor, sub.SubscriptionID)
		if d.MessageID != wantID || d.Publisher != publisher || !bytes.Equal(d.Payload, payload) || d.PublisherTraceparent != wantTrace {
			t.Fatalf("wrong publication returned for %q: id=%q publisher matches=%v trace=%q payload=%x", wantID, d.MessageID, d.Publisher == publisher, d.PublisherTraceparent, d.Payload)
		}
		return d
	}
	acked := claim("A", firstPublisherTraceparent)
	requireInboxError(t, s.Ack(ctx, actor, acked.Lease), nil)
	rejected := claim("a", firstPublisherTraceparent)
	requireInboxError(t, s.Reject(ctx, actor, rejected.Lease, "not accepted\x00"), nil)
	held := claim("A ", firstPublisherTraceparent)
	requireInboxError(t, store.Close(), nil)

	store = openInboxServer(t, driver, dsn)
	s = inboxServerService(t, store, time.Minute)
	for _, want := range []struct{ id, state, reason string }{
		{acked.DeliveryID, "acked", ""},
		{rejected.DeliveryID, "rejected", "not accepted\x00"},
	} {
		var state, reason string
		q := statement(`SELECT state, reason FROM inbox_deliveries WHERE id = ?`)
		err := store.db.QueryRowContext(ctx, q[store.dialect], []byte(want.id)).Scan(&state, &reason)
		requireInboxError(t, err, nil)
		if state != want.state || reason != want.reason {
			t.Fatalf("delivery %q reopened as %q (%q); want %q (%q)", want.id, state, reason, want.state, want.reason)
		}
	}
	queued := claim(long+"id", "")
	requireInboxError(t, s.Ack(ctx, actor, queued.Lease), nil)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
	requireInboxError(t, s.Ack(ctx, actor, acked.Lease), ErrStaleLease)
	requireInboxError(t, s.Reject(ctx, actor, rejected.Lease, "retry"), ErrStaleLease)
	requireInboxError(t, s.Reject(ctx, actor, held.Lease, "after restart"), nil)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
}

func testInboxServerRollback(t *testing.T, driver string) {
	ctx := t.Context()
	dsn := dbtest.DSN(t, driver)
	store := openInboxServer(t, driver, dsn)
	s := inboxServerService(t, store, time.Minute)
	actor := identity.Principal{TenantID: "rollback", SubjectID: "owner", Kind: identity.Workload}
	sub := SubscribeRequest{Topic: "signals", SubscriptionID: "worker"}
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	_, err := store.db.ExecContext(ctx, `ALTER TABLE inbox_deliveries ADD CONSTRAINT fail_publication CHECK (state <> 'pending')`)
	requireInboxError(t, err, nil)
	pub := PublishRequest{Topic: sub.Topic, MessageID: "retry", Payload: []byte("failed"), PublisherTraceparent: firstPublisherTraceparent}
	if err := s.Publish(ctx, actor, pub); err == nil {
		t.Fatal("publication unexpectedly survived a fan-out failure")
	}
	_, err = store.db.ExecContext(ctx, `ALTER TABLE inbox_deliveries DROP CONSTRAINT fail_publication`)
	requireInboxError(t, err, nil)
	requireInboxError(t, store.Close(), nil)
	s = inboxServerService(t, openInboxServer(t, driver, dsn), time.Minute)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
	pub.Payload, pub.PublisherTraceparent = []byte("retry"), secondPublisherTraceparent
	requireInboxError(t, s.Publish(ctx, actor, pub), nil)
	d := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	if d.PublisherTraceparent != pub.PublisherTraceparent || !bytes.Equal(d.Payload, pub.Payload) || d.MessageID != pub.MessageID {
		t.Fatalf("successful retry did not replace rolled back publication: %+v", d)
	}
	requireInboxError(t, s.Ack(ctx, actor, d.Lease), nil)
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
}
