package inbox

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestSQLiteFailedFanoutCanRetryAfterReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "inbox.sqlite")
	s, store := openTestInbox(t, path, time.Minute, time.Now)
	consumer := identity.Principal{TenantID: "tenant", SubjectID: "worker", Kind: identity.Workload}
	publisher := identity.Principal{TenantID: "tenant", SubjectID: "owner", Kind: identity.User}
	req := PublishRequest{Topic: "events", MessageID: "update", Payload: []byte("original")}
	for _, id := range []string{"one", "two"} {
		requireInboxError(t, s.Subscribe(ctx, consumer, SubscribeRequest{Topic: req.Topic, SubscriptionID: id}), nil)
	}
	// Fail delivery creation after the message insert. Reopening drops the
	// connection-local trigger without repairing any committed data.
	_, err := store.db.ExecContext(ctx, `CREATE TEMP TRIGGER fail_fanout BEFORE INSERT ON inbox_deliveries
BEGIN SELECT RAISE(ABORT, 'injected fanout failure'); END`)
	requireInboxError(t, err, nil)
	if err := s.Publish(ctx, publisher, req); err == nil || !strings.Contains(err.Error(), "injected fanout failure") {
		t.Fatalf("expected injected fanout failure, got %v", err)
	}
	requireInboxError(t, store.Close(), nil)

	s, _ = openTestInbox(t, path, time.Minute, time.Now)
	for _, id := range []string{"one", "two"} {
		assertNoInboxDelivery(t, s, consumer, id)
	}
	requireInboxError(t, s.Publish(ctx, publisher, req), nil)
	requireInboxError(t, s.Publish(ctx, publisher, req), nil)
	for _, id := range []string{"one", "two"} {
		d := claimTestDelivery(t, s, consumer, id)
		if d.Publisher != publisher || d.MessageID != req.MessageID || string(d.Payload) != "original" {
			t.Fatalf("subscription %q received %+v", id, d)
		}
		requireInboxError(t, s.Ack(ctx, consumer, d.Lease), nil)
		assertNoInboxDelivery(t, s, consumer, id)
	}
}
