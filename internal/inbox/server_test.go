package inbox

import (
	"bytes"
	"fmt"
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
	s, err := NewService(store, lease, identity.Namespaces{})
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
	testFirstInboxNamespaceRace(t, first, second)
	testInboxConcurrentPublishAndClaim(t, ctx, first, second)

	actor := identity.Actor{Namespace: "settlement", Principal: identity.Principal{SubjectID: "owner", Kind: identity.Workload}}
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

func testFirstInboxNamespaceRace(t *testing.T, first, second *Service) {
	t.Helper()
	ctx := t.Context()
	actor := identity.Actor{Namespace: "new-scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	pubs := [2]PublishRequest{
		{Topic: "signals", MessageID: "first", Payload: []byte("one")},
		{Topic: "signals", MessageID: "first", Payload: []byte("two")},
	}
	start := make(chan struct{})
	var done [2]chan error
	for i, s := range [2]*Service{first, second} {
		done[i] = make(chan error, 1)
		go func() {
			<-start
			done[i] <- s.Publish(ctx, actor, pubs[i])
		}()
	}
	close(start)
	a, b := <-done[0], <-done[1]
	winner := pubs[0]
	if a == nil {
		requireInboxError(t, b, ErrConflict)
	} else {
		requireInboxError(t, a, ErrConflict)
		requireInboxError(t, b, nil)
		winner = pubs[1]
	}
	sub := SubscribeRequest{Topic: winner.Topic, SubscriptionID: "late"}
	requireInboxError(t, first.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, second.Publish(ctx, actor, winner), nil)
	assertNoInboxDelivery(t, first, actor, sub.SubscriptionID)
}

func TestInboxServerMySQLRepeatedHour(t *testing.T) {
	ctx := t.Context()
	store := openInboxServer(t, "mysql", dbtest.DSN(t, "mysql"))
	// SET timestamp and time_zone are session-local. Keep all calls on the
	// same real MySQL session, without changing the server or sleeping.
	store.db.SetMaxOpenConns(1)
	store.db.SetConnMaxLifetime(0)
	_, err := store.db.ExecContext(ctx, `SET SESSION time_zone = 'America/New_York'`)
	requireInboxError(t, err, nil)
	setClock := func(instant time.Time) {
		t.Helper()
		stamp := fmt.Sprintf("%d.%06d", instant.Unix(), instant.Nanosecond()/1000)
		_, err := store.db.ExecContext(ctx, `SET SESSION timestamp = `+stamp)
		requireInboxError(t, err, nil)
	}
	localTime := func() string {
		t.Helper()
		var local string
		err := store.db.QueryRowContext(ctx, `SELECT DATE_FORMAT(NOW(6), '%Y-%m-%d %H:%i:%s.%f')`).Scan(&local)
		requireInboxError(t, err, nil)
		return local
	}

	start := time.Date(2025, 11, 2, 5, 30, 0, 123456000, time.UTC)
	setClock(start)
	wall := localTime()
	actor := identity.Actor{Namespace: "clock", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	sub := SubscribeRequest{Topic: "signals", SubscriptionID: "clock"}
	s := inboxServerService(t, store, time.Hour)
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, s.Publish(ctx, actor, PublishRequest{Topic: sub.Topic, MessageID: "fall-back"}), nil)
	held := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	end := start.Add(time.Hour)
	if !held.ExpiresAt.Equal(end) {
		t.Fatalf("claimed at %v: expires at %v, want %v", start, held.ExpiresAt, end)
	}
	setClock(end.Add(-time.Microsecond))
	assertNoInboxDelivery(t, s, actor, sub.SubscriptionID)
	setClock(end)
	if wall != localTime() {
		t.Fatal("fixture did not exercise the same wall time twice")
	}
	requireInboxError(t, s.Ack(ctx, actor, held.Lease), ErrStaleLease)
	fresh := claimTestDelivery(t, inboxServerService(t, store, math.MaxInt64), actor, sub.SubscriptionID)
	if fresh.DeliveryID != held.DeliveryID || fresh.Token == held.Token || !fresh.ExpiresAt.Equal(end.Add(math.MaxInt64)) {
		t.Fatalf("at expiry %v: original lease %+v, renewed lease %+v", end, held.Lease, fresh.Lease)
	}
	requireInboxError(t, s.Ack(ctx, actor, fresh.Lease), nil)
}

func testReopenInboxServer(t *testing.T, driver string) {
	ctx := t.Context()
	dsn := dbtest.DSN(t, driver)
	store := openInboxServer(t, driver, dsn)
	s := inboxServerService(t, store, math.MaxInt64)
	long := strings.Repeat("識", 2000) + "\x00"
	actor := identity.Actor{Namespace: long + "scope", Principal: identity.Principal{SubjectID: long + "owner", Kind: identity.Workload}}
	publisher := identity.Actor{Namespace: actor.Namespace, Principal: identity.Principal{SubjectID: long + "user", Kind: identity.User}}
	sub := SubscribeRequest{Topic: long + "topic ", SubscriptionID: long + "sink"}
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	other := actor
	other.Namespace += "\x00"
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
		if d.MessageID != wantID || d.Publisher != publisher.Principal || !bytes.Equal(d.Payload, payload) || d.PublisherTraceparent != wantTrace {
			t.Fatalf("wrong publication returned for %q: id=%q publisher matches=%v trace=%q payload=%x", wantID, d.MessageID, d.Publisher == publisher.Principal, d.PublisherTraceparent, d.Payload)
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
	actor := identity.Actor{Namespace: "rollback", Principal: identity.Principal{SubjectID: "owner", Kind: identity.Workload}}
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
