package inbox

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const (
	firstPublisherTraceparent  = "00-11111111111111111111111111111111-2222222222222222-01"
	secondPublisherTraceparent = "00-33333333333333333333333333333333-4444444444444444-00"
)

func TestInboxPublisherTraceUpgradeAndReplay(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "upgrade.sqlite")
	publisher := identity.Principal{TenantID: "tenant", SubjectID: "publisher", Kind: identity.User}
	consumer := identity.Principal{TenantID: publisher.TenantID, SubjectID: "worker", Kind: identity.Workload}
	sub := SubscribeRequest{Topic: "signals", SubscriptionID: "execution"}
	s, store := openTestInbox(t, path, time.Minute, time.Now)
	requireInboxError(t, s.Subscribe(ctx, consumer, sub), nil)
	legacy := PublishRequest{Topic: sub.Topic, MessageID: "legacy", Payload: []byte("published before upgrade")}
	requireInboxError(t, s.Publish(ctx, publisher, legacy), nil)
	// Leave only the old schema and its existing message, subscription, and delivery.
	_, err := store.db.ExecContext(ctx, `DROP TABLE inbox_publisher_traces`)
	requireInboxError(t, err, nil)
	requireInboxError(t, store.Close(), nil)

	s, store = openTestInbox(t, path, time.Minute, time.Now)
	legacy.PublisherTraceparent = firstPublisherTraceparent
	requireInboxError(t, s.Publish(ctx, publisher, legacy), nil)
	invalid := PublishRequest{Topic: sub.Topic, MessageID: "invalid", PublisherTraceparent: "00-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA-4444444444444444-01"}
	requireInboxError(t, s.Publish(ctx, publisher, invalid), nil)
	invalid.PublisherTraceparent = secondPublisherTraceparent
	requireInboxError(t, s.Publish(ctx, publisher, invalid), nil)

	traced := PublishRequest{Topic: sub.Topic, MessageID: "traced", PublisherTraceparent: firstPublisherTraceparent}
	// Match the RPC's exact publication budget; trace metadata must not reduce it.
	const rawLimit = (4 << 20) - 1024 - 128
	traced.Payload = bytes.Repeat([]byte{0xa5}, rawLimit-len(traced.MessageID)-len(publisher.TenantID)-len(publisher.SubjectID)-len(publisher.Kind))
	requireInboxError(t, s.Publish(ctx, publisher, traced), nil)
	traced.PublisherTraceparent = secondPublisherTraceparent
	requireInboxError(t, s.Publish(ctx, publisher, traced), nil)
	otherPublisher := publisher
	otherPublisher.Kind = identity.Workload
	requireInboxError(t, s.Publish(ctx, otherPublisher, traced), ErrConflict)
	requireInboxError(t, store.Close(), nil)

	s, _ = openTestInbox(t, path, time.Minute, time.Now)
	for _, want := range []PublishRequest{
		{MessageID: legacy.MessageID, Payload: legacy.Payload},
		{MessageID: invalid.MessageID},
		{MessageID: traced.MessageID, Payload: traced.Payload, PublisherTraceparent: firstPublisherTraceparent},
	} {
		d := claimTestDelivery(t, s, consumer, sub.SubscriptionID)
		if d.MessageID != want.MessageID || d.Publisher != publisher || d.PublisherTraceparent != want.PublisherTraceparent || !bytes.Equal(d.Payload, want.Payload) {
			t.Fatalf("claim %q: got message %q, publisher %+v, traceparent %q, payload bytes %d (want %d)",
				want.MessageID, d.MessageID, d.Publisher, d.PublisherTraceparent, len(d.Payload), len(want.Payload))
		}
		requireInboxError(t, s.Ack(ctx, consumer, d.Lease), nil)
	}
	assertNoInboxDelivery(t, s, consumer, sub.SubscriptionID)
}

func TestInboxPublisherTraceRollsBackAfterWrite(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "rollback.sqlite")
	publisher := identity.Principal{TenantID: "tenant", SubjectID: "publisher", Kind: identity.User}
	consumers := []identity.Principal{
		{TenantID: publisher.TenantID, SubjectID: "first", Kind: identity.Workload},
		{TenantID: publisher.TenantID, SubjectID: "second", Kind: identity.Workload},
	}
	s, store := openTestInbox(t, path, time.Minute, time.Now)
	req := PublishRequest{Topic: "signals", MessageID: "retry", Payload: []byte("signal"), PublisherTraceparent: firstPublisherTraceparent}
	for _, consumer := range consumers {
		requireInboxError(t, s.Subscribe(ctx, consumer, SubscribeRequest{Topic: req.Topic, SubscriptionID: consumer.SubjectID}), nil)
	}
	// FAIL leaves earlier statement writes intact. Only exercise rollback once
	// both the trace row and the first delivery have been successfully inserted.
	_, err := store.db.ExecContext(ctx, `
CREATE TRIGGER fail_traced_fanout BEFORE INSERT ON inbox_deliveries
WHEN EXISTS (SELECT 1 FROM inbox_publisher_traces WHERE message = NEW.message AND traceparent = '`+firstPublisherTraceparent+`')
 AND EXISTS (SELECT 1 FROM inbox_deliveries WHERE message = NEW.message)
BEGIN
    SELECT RAISE(FAIL, 'injected traced fan-out failure');
END;`)
	requireInboxError(t, err, nil)
	if err := s.Publish(ctx, publisher, req); err == nil || !strings.Contains(err.Error(), "injected traced fan-out failure") {
		t.Fatalf("publish should fail after writing the publisher traceparent and first delivery: %v", err)
	}
	requireInboxError(t, store.Close(), nil)

	s, store = openTestInbox(t, path, time.Minute, time.Now)
	var messages, deliveries, traces int
	err = store.db.QueryRowContext(ctx, `
SELECT (SELECT COUNT(*) FROM inbox_messages), (SELECT COUNT(*) FROM inbox_deliveries),
       (SELECT COUNT(*) FROM inbox_publisher_traces)`).Scan(&messages, &deliveries, &traces)
	requireInboxError(t, err, nil)
	if messages != 0 || deliveries != 0 || traces != 0 {
		t.Fatalf("failed publish persisted rows: messages=%d deliveries=%d traces=%d", messages, deliveries, traces)
	}
	req.PublisherTraceparent = secondPublisherTraceparent
	requireInboxError(t, s.Publish(ctx, publisher, req), nil)
	for _, consumer := range consumers {
		d := claimTestDelivery(t, s, consumer, consumer.SubjectID)
		if d.MessageID != req.MessageID || d.Publisher != publisher || d.PublisherTraceparent != req.PublisherTraceparent || !bytes.Equal(d.Payload, req.Payload) {
			t.Fatalf("claim %q did not return the successful retry: %+v", consumer.SubjectID, d)
		}
		requireInboxError(t, s.Ack(ctx, consumer, d.Lease), nil)
		assertNoInboxDelivery(t, s, consumer, consumer.SubjectID)
	}
}
