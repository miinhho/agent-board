package integration

import (
	"context"
	"database/sql"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func awaitSignalAck(t *testing.T, ctx context.Context, database, namespace, subscription, message string) {
	t.Helper()
	path := filepath.ToSlash(database)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}
	db, err := sql.Open("sqlite", dsn.String())
	mustWork(t, err)
	defer func() { mustWork(t, db.Close()) }()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var count int
		var state string
		err := db.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(MAX(d.state), '')
FROM inbox_deliveries d
JOIN inbox_subscriptions s ON s.id = d.subscription
JOIN inbox_messages m ON m.sequence = d.message
WHERE s.namespace = ? AND s.name = ? AND m.message_id = ?`,
			namespace, subscription, message).Scan(&count, &state)
		mustWork(t, err)
		if count != 1 {
			t.Fatalf("signal %q has %d deliveries for subscription %q; want exactly one", message, count, subscription)
		}
		switch state {
		case "acked":
			return
		case "pending":
		default:
			t.Fatalf("signal %q settled as %q; want acked", message, state)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("signal %q remains unacknowledged: %v", message, ctx.Err())
		case <-ticker.C:
		}
	}
}
