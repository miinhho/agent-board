package storage

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

func TestInboxStorageContract(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			t.Run("routing", func(t *testing.T) {
				store := openContractStore(t, driver, contractTarget(t, driver))
				testInboxRoutesAndAuthorizes(t, contractService(t, store, time.Minute))
			})
			t.Run("claim_without_lock", func(t *testing.T) { testClaimWithoutLock(t, driver) })
			t.Run("competing", func(t *testing.T) { testCompetingStores(t, driver) })
			t.Run("reopen", func(t *testing.T) { testReopenInbox(t, driver) })
			t.Run("rollback", func(t *testing.T) { testInboxRollback(t, driver) })
			t.Run("incompatible", func(t *testing.T) { testIncompatibleInbox(t, driver) })
		})
	}
}

type contractStore interface {
	inbox.Store
	Close() error
	testDB() *sql.DB
}

func (s *SQLiteStore) testDB() *sql.DB { return s.db }
func (s *ServerStore) testDB() *sql.DB { return s.db }

func contractTarget(t *testing.T, driver string) string {
	t.Helper()
	if driver == "sqlite" {
		return filepath.Join(t.TempDir(), "inbox.sqlite")
	}
	return dbtest.DSN(t, driver)
}

func openContractTarget(ctx context.Context, driver, target string) (contractStore, error) {
	if driver == "sqlite" {
		store, err := OpenSQLite(ctx, target)
		if err != nil {
			return nil, err
		}
		return store, nil
	}
	store, err := OpenServerStore(ctx, driver, target)
	if err != nil {
		return nil, err
	}
	return store, nil
}

func openContractStore(t *testing.T, driver, target string) contractStore {
	t.Helper()
	store, err := openContractTarget(t.Context(), driver, target)
	requireInboxError(t, err, nil)
	t.Cleanup(func() { requireInboxError(t, store.Close(), nil) })
	return store
}

func contractService(t *testing.T, store inbox.Store, lease time.Duration) *inbox.Service {
	t.Helper()
	s, err := inbox.NewService(store, lease, identity.Namespaces{})
	requireInboxError(t, err, nil)
	return s
}

func fixtureID(driver, value string) any {
	if driver == "sqlite" {
		return value
	}
	return []byte(value)
}

// These fixture statements have only one parameter.
func fixtureBind(driver, statement string) string {
	if driver == "postgres" {
		return strings.Replace(statement, "?", "$1", 1)
	}
	return statement
}

func testClaimWithoutLock(t *testing.T, driver string) {
	t.Helper()
	ctx := t.Context()
	target := contractTarget(t, driver)
	store, blocker := openContractStore(t, driver, target), openContractStore(t, driver, target)
	actor := identity.Actor{Namespace: "probe", Principal: identity.Principal{SubjectID: "owner", Kind: identity.Workload}}
	for _, name := range []string{"empty", "held", "settled"} {
		requireInboxError(t, store.Subscribe(ctx, actor, inbox.SubscribeRequest{Topic: name, SubscriptionID: name}), nil)
	}
	s := contractService(t, store, time.Hour)
	for _, name := range []string{"held", "settled"} {
		requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: name, MessageID: name}), nil)
		delivery := claimTestDelivery(t, s, actor, name)
		if name == "settled" {
			requireInboxError(t, s.Ack(ctx, actor, delivery.Lease), nil)
		}
	}

	if driver == "sqlite" {
		// The immediate transaction reserves the writer; fail promptly if Claim tries to take it too.
		_, err := store.testDB().ExecContext(ctx, `PRAGMA busy_timeout = 0`)
		requireInboxError(t, err, nil)
	}
	tx, err := blocker.testDB().BeginTx(ctx, nil)
	requireInboxError(t, err, nil)
	defer func() { _ = tx.Rollback() }()
	if driver != "sqlite" {
		rows, err := tx.QueryContext(ctx, `SELECT id FROM inbox_subscriptions FOR UPDATE`)
		requireInboxError(t, err, nil)
		for rows.Next() {
		}
		requireInboxError(t, rows.Close(), nil)
		requireInboxError(t, rows.Err(), nil)
	}

	other := actor
	other.SubjectID += " "
	for _, check := range []struct {
		actor identity.Actor
		name  string
		err   error
	}{
		{actor, "empty", nil},
		{actor, "held", nil},
		{actor, "settled", nil},
		{other, "empty", inbox.ErrPermissionDenied},
		{actor, "missing", inbox.ErrNotFound},
	} {
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		delivery, found, err := s.Claim(probeCtx, check.actor, check.name)
		cancel()
		if found {
			t.Fatalf("claim %q under a held write lock returned %+v", check.name, delivery)
		}
		if !errors.Is(err, check.err) {
			t.Fatalf("claim %q as %q under a held write lock: %v, want %v", check.name, check.actor.SubjectID, err, check.err)
		}
	}
	requireInboxError(t, tx.Rollback(), nil)

	publisher := contractService(t, blocker, time.Hour)
	requireInboxError(t, publisher.Publish(ctx, other, inbox.PublishRequest{Topic: "empty", MessageID: "peer"}), nil)
	delivery := claimTestDelivery(t, s, actor, "empty")
	if delivery.MessageID != "peer" || delivery.Publisher != other.Principal {
		t.Fatalf("claim did not see the peer's publication: %+v", delivery)
	}
	requireInboxError(t, s.Ack(ctx, actor, delivery.Lease), nil)
}

func testCompetingStores(t *testing.T, driver string) {
	ctx := t.Context()
	dsn := contractTarget(t, driver)
	type opening struct {
		store contractStore
		err   error
	}
	opened := make(chan opening, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			store, err := openContractTarget(ctx, driver, dsn)
			opened <- opening{store, err}
		}()
	}
	close(start)
	var stores [2]contractStore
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
	first, second := contractService(t, stores[0], time.Minute), contractService(t, stores[1], time.Minute)
	testFirstInboxNamespaceRace(t, first, second)
	testInboxConcurrentPublishAndClaim(t, ctx, first, second)

	actor := identity.Actor{Namespace: "settlement", Principal: identity.Principal{SubjectID: "owner", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "signals", SubscriptionID: "worker"}
	requireInboxError(t, first.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, first.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "stale"}), nil)
	old := claimTestDelivery(t, first, actor, sub.SubscriptionID)
	expire := `UPDATE inbox_deliveries SET expires_seconds=1, expires_nanos=0 WHERE id=?`
	_, err := stores[0].testDB().ExecContext(ctx, fixtureBind(driver, expire), fixtureID(driver, old.DeliveryID))
	requireInboxError(t, err, nil)
	// Expiry comes from storage, even if the old claimant extends its receipt.
	old.ExpiresAt = old.ExpiresAt.Add(time.Hour)
	settled := make(chan error, 1)
	go func() { settled <- first.Reject(ctx, actor, old.Lease, "obsolete") }()
	fresh := claimTestDelivery(t, second, actor, sub.SubscriptionID)
	requireInboxError(t, <-settled, inbox.ErrStaleLease)
	if fresh.DeliveryID != old.DeliveryID || fresh.Token == old.Token {
		t.Fatalf("reclaim: old=%+v fresh=%+v", old.Lease, fresh.Lease)
	}
	requireInboxError(t, first.Ack(ctx, actor, old.Lease), inbox.ErrStaleLease)
	go func() { settled <- first.Ack(ctx, actor, fresh.Lease) }()
	reject := second.Reject(ctx, actor, fresh.Lease, "invalid")
	ack := <-settled
	if ack == nil {
		requireInboxError(t, reject, inbox.ErrStaleLease)
	} else {
		requireInboxError(t, ack, inbox.ErrStaleLease)
		requireInboxError(t, reject, nil)
	}
	assertNoInboxDelivery(t, second, actor, sub.SubscriptionID)
}

func testFirstInboxNamespaceRace(t *testing.T, first, second *inbox.Service) {
	t.Helper()
	ctx := t.Context()
	actor := identity.Actor{Namespace: "new-scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	pubs := [2]inbox.PublishRequest{
		{Topic: "signals", MessageID: "first", Payload: []byte("one")},
		{Topic: "signals", MessageID: "first", Payload: []byte("two")},
	}
	start := make(chan struct{})
	var done [2]chan error
	for i, s := range [2]*inbox.Service{first, second} {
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
		requireInboxError(t, b, inbox.ErrConflict)
	} else {
		requireInboxError(t, a, inbox.ErrConflict)
		requireInboxError(t, b, nil)
		winner = pubs[1]
	}
	sub := inbox.SubscribeRequest{Topic: winner.Topic, SubscriptionID: "late"}
	requireInboxError(t, first.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, second.Publish(ctx, actor, winner), nil)
	assertNoInboxDelivery(t, first, actor, sub.SubscriptionID)
}

func TestInboxServerMySQLRepeatedHour(t *testing.T) {
	ctx := t.Context()
	store := openContractStore(t, "mysql", dbtest.DSN(t, "mysql"))
	// SET timestamp and time_zone are session-local. Keep all calls on the
	// same real MySQL session, without changing the server or sleeping.
	store.testDB().SetMaxOpenConns(1)
	store.testDB().SetConnMaxLifetime(0)
	_, err := store.testDB().ExecContext(ctx, `SET SESSION time_zone = 'America/New_York'`)
	requireInboxError(t, err, nil)
	setClock := func(instant time.Time) {
		t.Helper()
		stamp := fmt.Sprintf("%d.%06d", instant.Unix(), instant.Nanosecond()/1000)
		_, err := store.testDB().ExecContext(ctx, `SET SESSION timestamp = `+stamp)
		requireInboxError(t, err, nil)
	}
	localTime := func() string {
		t.Helper()
		var local string
		err := store.testDB().QueryRowContext(ctx, `SELECT DATE_FORMAT(NOW(6), '%Y-%m-%d %H:%i:%s.%f')`).Scan(&local)
		requireInboxError(t, err, nil)
		return local
	}

	start := time.Date(2025, 11, 2, 5, 30, 0, 123456000, time.UTC)
	setClock(start)
	wall := localTime()
	actor := identity.Actor{Namespace: "clock", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "signals", SubscriptionID: "clock"}
	s := contractService(t, store, time.Hour)
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "fall-back"}), nil)
	requireInboxError(t, s.Publish(ctx, actor, inbox.PublishRequest{Topic: sub.Topic, MessageID: "settle-at-expiry"}), nil)
	held := claimTestDelivery(t, s, actor, sub.SubscriptionID)
	expiring := claimTestDelivery(t, s, actor, sub.SubscriptionID)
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
	fresh := claimTestDelivery(t, contractService(t, store, math.MaxInt64), actor, sub.SubscriptionID)
	if fresh.DeliveryID != held.DeliveryID || fresh.Token == held.Token || !fresh.ExpiresAt.Equal(end.Add(math.MaxInt64)) {
		t.Fatalf("at expiry %v: original lease %+v, renewed lease %+v", end, held.Lease, fresh.Lease)
	}
	requireInboxError(t, s.Ack(ctx, actor, held.Lease), inbox.ErrStaleLease)
	requireInboxError(t, s.Ack(ctx, actor, expiring.Lease), inbox.ErrStaleLease)
	requireInboxError(t, s.Ack(ctx, actor, fresh.Lease), nil)
}

func testReopenInbox(t *testing.T, driver string) {
	ctx := t.Context()
	dsn := contractTarget(t, driver)
	store := openContractStore(t, driver, dsn)
	leaseDuration := time.Duration(math.MaxInt64)
	long := strings.Repeat("識", 2000) + "\x00"
	actor := identity.Actor{Namespace: long + "scope", Principal: identity.Principal{SubjectID: long + "owner", Kind: identity.Workload}}
	publisher := identity.Actor{Namespace: actor.Namespace, Principal: identity.Principal{SubjectID: long + "user", Kind: identity.User}}
	sub := inbox.SubscribeRequest{Topic: long + "topic ", SubscriptionID: long + "sink"}
	requireInboxError(t, store.Subscribe(ctx, actor, sub), nil)
	if driver != "sqlite" {
		// Simulate equal lookup hashes with unequal original identifiers.
		for _, check := range []struct{ update, original string }{
			{"UPDATE inbox_namespaces SET namespace_id=?", actor.Namespace},
			{"UPDATE inbox_subscriptions SET name=?", sub.SubscriptionID},
		} {
			query := fixtureBind(driver, check.update)
			_, err := store.testDB().ExecContext(ctx, query, []byte(check.original+" "))
			requireInboxError(t, err, nil)
			_, found, err := store.Claim(ctx, actor, sub.SubscriptionID, leaseDuration)
			requireInboxError(t, err, inbox.ErrNotFound)
			if found {
				t.Fatal("claim returned a delivery for a different original identifier")
			}
			_, err = store.testDB().ExecContext(ctx, query, []byte(check.original))
			requireInboxError(t, err, nil)
		}
	}
	other := actor
	other.Namespace += "\x00"
	_, _, err := store.Claim(ctx, other, sub.SubscriptionID, leaseDuration)
	requireInboxError(t, err, inbox.ErrNotFound)
	_, _, err = store.Claim(ctx, actor, sub.SubscriptionID+"\x00", leaseDuration)
	requireInboxError(t, err, inbox.ErrNotFound)
	other = actor
	other.SubjectID += "\x00"
	_, _, err = store.Claim(ctx, other, sub.SubscriptionID, leaseDuration)
	requireInboxError(t, err, inbox.ErrPermissionDenied)
	requireInboxError(t, store.Subscribe(ctx, actor, inbox.SubscribeRequest{
		SubscriptionID: sub.SubscriptionID, Topic: strings.TrimSuffix(sub.Topic, " "),
	}), inbox.ErrConflict)
	payload := []byte{0, 0xfe, 0xff, 0, 1}
	for i, id := range []string{"A", "a", "A ", long + "id"} {
		pub := inbox.PublishRequest{Topic: sub.Topic, MessageID: id, Payload: payload, PublisherTraceparent: firstPublisherTraceparent}
		if i == 3 {
			pub.PublisherTraceparent = ""
		}
		requireInboxError(t, store.Publish(ctx, publisher, pub), nil)
		pub.PublisherTraceparent = secondPublisherTraceparent
		requireInboxError(t, store.Publish(ctx, publisher, pub), nil)
	}
	claim := func(wantID, wantTrace string) inbox.Delivery {
		t.Helper()
		d, found, err := store.Claim(ctx, actor, sub.SubscriptionID, leaseDuration)
		requireInboxError(t, err, nil)
		if !found {
			t.Fatalf("no delivery for %q", wantID)
		}
		if d.MessageID != wantID || d.Publisher != publisher.Principal || !bytes.Equal(d.Payload, payload) || d.PublisherTraceparent != wantTrace {
			t.Fatalf("wrong publication returned for %q: id=%q publisher matches=%v trace=%q payload=%x", wantID, d.MessageID, d.Publisher == publisher.Principal, d.PublisherTraceparent, d.Payload)
		}
		return d
	}
	acked := claim("A", firstPublisherTraceparent)
	requireInboxError(t, store.Ack(ctx, actor, acked.Lease), nil)
	rejected := claim("a", firstPublisherTraceparent)
	requireInboxError(t, store.Reject(ctx, actor, rejected.Lease, "not accepted\x00"), nil)
	held := claim("A ", firstPublisherTraceparent)
	requireInboxError(t, store.Close(), nil)

	store = openContractStore(t, driver, dsn)
	leaseDuration = time.Minute
	for _, want := range []struct{ id, state, reason string }{
		{acked.DeliveryID, "acked", ""},
		{rejected.DeliveryID, "rejected", "not accepted\x00"},
	} {
		view, err := store.GetDelivery(ctx, actor.Namespace, sub.SubscriptionID, want.id)
		requireInboxError(t, err, nil)
		if view.State != want.state || view.RejectionReason != want.reason {
			t.Fatalf("delivery %q reopened as %q (%q); want %q (%q)", want.id, view.State, view.RejectionReason, want.state, want.reason)
		}
	}
	queued := claim(long+"id", "")
	requireInboxError(t, store.Ack(ctx, actor, queued.Lease), nil)
	assertEmpty := func() {
		t.Helper()
		d, found, err := store.Claim(ctx, actor, sub.SubscriptionID, leaseDuration)
		requireInboxError(t, err, nil)
		if found {
			t.Fatalf("settled or still-leased publication was redelivered: %q", d.MessageID)
		}
	}
	assertEmpty()
	requireInboxError(t, store.Ack(ctx, actor, acked.Lease), inbox.ErrStaleLease)
	requireInboxError(t, store.Reject(ctx, actor, rejected.Lease, "retry"), inbox.ErrStaleLease)
	requireInboxError(t, store.Reject(ctx, actor, held.Lease, "after restart"), nil)
	assertEmpty()
}

func testInboxRollback(t *testing.T, driver string) {
	ctx := t.Context()
	dsn := contractTarget(t, driver)
	store := openContractStore(t, driver, dsn)
	s := contractService(t, store, time.Minute)
	actor := identity.Actor{Namespace: "rollback", Principal: identity.Principal{SubjectID: "owner", Kind: identity.Workload}}
	sub := inbox.SubscribeRequest{Topic: "signals", SubscriptionID: "worker"}
	requireInboxError(t, s.Subscribe(ctx, actor, sub), nil)
	inject := `ALTER TABLE inbox_deliveries ADD CONSTRAINT fail_publication CHECK (state <> 'pending')`
	restore := `ALTER TABLE inbox_deliveries DROP CONSTRAINT fail_publication`
	switch driver {
	case "sqlite":
		inject = `CREATE TRIGGER fail_publication BEFORE INSERT ON inbox_deliveries BEGIN SELECT RAISE(FAIL, 'injected fan-out failure'); END`
		restore = `DROP TRIGGER fail_publication`
	case "mysql":
		restore = `ALTER TABLE inbox_deliveries DROP CHECK fail_publication`
	}
	_, err := store.testDB().ExecContext(ctx, inject)
	requireInboxError(t, err, nil)
	pub := inbox.PublishRequest{Topic: sub.Topic, MessageID: "retry", Payload: []byte("failed"), PublisherTraceparent: firstPublisherTraceparent}
	if err := s.Publish(ctx, actor, pub); err == nil {
		t.Fatal("publication unexpectedly survived a fan-out failure")
	}
	_, err = store.testDB().ExecContext(ctx, restore)
	requireInboxError(t, err, nil)
	requireInboxError(t, store.Close(), nil)
	s = contractService(t, openContractStore(t, driver, dsn), time.Minute)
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

func testIncompatibleInbox(t *testing.T, driver string) {
	ctx := t.Context()
	target := contractTarget(t, driver)
	store := openContractStore(t, driver, target)
	actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	requireInboxError(t, store.Publish(ctx, actor, inbox.PublishRequest{Topic: "topic", MessageID: "persisted"}), nil)
	_, err := store.testDB().ExecContext(ctx, `ALTER TABLE inbox_messages DROP COLUMN payload`)
	requireInboxError(t, err, nil)
	requireInboxError(t, store.Close(), nil)

	if reopened, err := openContractTarget(ctx, driver, target); reopened != nil {
		_ = reopened.Close()
		t.Fatal("opened database with an incomplete Inbox schema")
	} else {
		requireInboxError(t, err, schemainit.ErrIncompatible)
	}

	var db *sql.DB
	if driver == "sqlite" {
		db, err = sql.Open("sqlite", target)
	} else {
		db, err = serverdb.Open(ctx, driver, target)
	}
	requireInboxError(t, err, nil)
	t.Cleanup(func() { requireInboxError(t, db.Close(), nil) })
	var id string
	requireInboxError(t, db.QueryRowContext(ctx, `SELECT message_id FROM inbox_messages`).Scan(&id), nil)
	if id != "persisted" {
		t.Fatalf("refusal changed stored message: %q", id)
	}
	if err := db.QueryRowContext(ctx, `SELECT payload FROM inbox_messages`).Scan(new([]byte)); err == nil {
		t.Fatal("reopening repaired the incompatible schema")
	}
}
