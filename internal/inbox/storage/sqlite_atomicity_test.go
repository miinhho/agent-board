package storage

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestInboxSQLitePublishRollsBackFailedFanOut(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "fan-out.sqlite")
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	s, store := openTestInbox(t, path, time.Minute, clock)
	publisher := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "owner", Kind: identity.User}}
	consumers := []identity.Actor{
		{Namespace: publisher.Namespace, Principal: identity.Principal{SubjectID: "first", Kind: identity.Workload}},
		{Namespace: publisher.Namespace, Principal: identity.Principal{SubjectID: "second", Kind: identity.Workload}},
	}
	req := inbox.PublishRequest{Topic: "signals", MessageID: "original", Payload: []byte("original payload")}
	for _, consumer := range consumers {
		requireInboxError(t, s.Subscribe(ctx, consumer, inbox.SubscribeRequest{Topic: req.Topic, SubscriptionID: consumer.SubjectID}), nil)
	}

	// FAIL leaves prior rows from the INSERT intact, so only a transaction rollback
	// removes both the message and the first delivery. The trigger needs no row order.
	_, err := store.db.ExecContext(ctx, `
CREATE TRIGGER fail_second_delivery BEFORE INSERT ON inbox_deliveries
WHEN EXISTS (SELECT 1 FROM inbox_messages WHERE sequence = NEW.message)
 AND EXISTS (SELECT 1 FROM inbox_deliveries WHERE message = NEW.message)
BEGIN
    SELECT RAISE(FAIL, 'injected second delivery failure');
END;`)
	requireInboxError(t, err, nil)
	if err := s.Publish(ctx, publisher, req); err == nil || !strings.Contains(err.Error(), "injected second delivery failure") {
		t.Fatalf("publish should hit the second-delivery fault: %v", err)
	}
	requireInboxError(t, store.Close(), nil)

	s, store = openTestInbox(t, path, time.Minute, clock)
	for _, consumer := range consumers {
		assertNoInboxDelivery(t, s, consumer, consumer.SubjectID)
	}
	_, err = store.db.ExecContext(ctx, `DROP TRIGGER fail_second_delivery`)
	requireInboxError(t, err, nil)
	requireInboxError(t, s.Publish(ctx, publisher, req), nil)
	for _, consumer := range consumers {
		d := claimTestDelivery(t, s, consumer, consumer.SubjectID)
		if d.SubscriptionID != consumer.SubjectID || d.Publisher != publisher.Principal || d.MessageID != req.MessageID || !bytes.Equal(d.Payload, req.Payload) {
			t.Fatalf("claim %q did not return its delivery of the original publication: %+v", consumer.SubjectID, d)
		}
		requireInboxError(t, s.Ack(ctx, consumer, d.Lease), nil)
		assertNoInboxDelivery(t, s, consumer, consumer.SubjectID)
	}
}
