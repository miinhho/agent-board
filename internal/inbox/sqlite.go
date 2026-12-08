package inbox

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS inbox_messages (
    sequence        INTEGER PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    message_id      TEXT NOT NULL,
    topic           TEXT NOT NULL,
    publisher_id    TEXT NOT NULL,
    publisher_kind  TEXT NOT NULL,
    payload         BLOB NOT NULL,
    UNIQUE (tenant_id, message_id)
) STRICT;
CREATE TABLE IF NOT EXISTS inbox_subscriptions (
    id              INTEGER PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    name            TEXT NOT NULL,
    topic           TEXT NOT NULL,
    workload_id     TEXT NOT NULL,
    UNIQUE (tenant_id, name)
) STRICT;
CREATE INDEX IF NOT EXISTS inbox_subscription_topic ON inbox_subscriptions (tenant_id, topic);
CREATE TABLE IF NOT EXISTS inbox_deliveries (
    id              TEXT PRIMARY KEY NOT NULL,
    subscription    INTEGER NOT NULL REFERENCES inbox_subscriptions(id),
    message         INTEGER NOT NULL REFERENCES inbox_messages(sequence),
    state           TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'acked', 'rejected')),
    token           TEXT,
    expires_seconds INTEGER,
    expires_nanos   INTEGER,
    reason          TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS inbox_claim_order ON inbox_deliveries (subscription, message) WHERE state = 'pending';
CREATE TABLE IF NOT EXISTS inbox_publisher_traces (
    message     INTEGER PRIMARY KEY REFERENCES inbox_messages(sequence),
    traceparent TEXT NOT NULL
) STRICT;
`

type sqliteStore struct {
	db *sql.DB
}

type subscription struct {
	key   int64
	topic string
	owner string
}

func openSQLite(path string) (*sqliteStore, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve inbox database path: %w", err)
	}
	uriPath := filepath.ToSlash(abs)
	if !strings.HasPrefix(uriPath, "/") {
		uriPath = "/" + uriPath
	}
	uri := url.URL{Scheme: "file", Path: uriPath, RawQuery: url.Values{
		"_pragma": {"busy_timeout(5000)", "foreign_keys(1)", "journal_mode(WAL)", "synchronous(FULL)"},
		"_txlock": {"immediate"},
	}.Encode()}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, fmt.Errorf("open inbox database: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := initSQLite(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize inbox database: %w", err)
	}
	return &sqliteStore{db: db}, nil
}

func initSQLite(db *sql.DB) error {
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *sqliteStore) publish(ctx context.Context, actor identity.Principal, req PublishRequest) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin inbox publication: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var seq int64
	err = tx.QueryRowContext(ctx, `
INSERT INTO inbox_messages (tenant_id, message_id, topic, publisher_id, publisher_kind, payload)
VALUES (?, ?, ?, ?, ?, COALESCE(?, X''))
ON CONFLICT (tenant_id, message_id) DO NOTHING RETURNING sequence`,
		actor.TenantID, req.MessageID, req.Topic, actor.SubjectID, actor.Kind, req.Payload).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		var matches bool
		if err := tx.QueryRowContext(ctx, `
SELECT EXISTS(SELECT 1 FROM inbox_messages WHERE tenant_id = ? AND message_id = ?
              AND topic = ? AND publisher_id = ? AND publisher_kind = ? AND payload = COALESCE(?, X''))`,
			actor.TenantID, req.MessageID, req.Topic, actor.SubjectID, actor.Kind, req.Payload).Scan(&matches); err != nil {
			return fmt.Errorf("check inbox publication identity: %w", err)
		}
		if !matches {
			return ErrConflict
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("store inbox message: %w", err)
	}
	if req.PublisherTraceparent != "" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO inbox_publisher_traces (message, traceparent) VALUES (?, ?)`,
			seq, req.PublisherTraceparent); err != nil {
			return fmt.Errorf("store inbox publisher traceparent: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO inbox_deliveries (id, subscription, message)
SELECT lower(hex(randomblob(16))), id, ? FROM inbox_subscriptions WHERE tenant_id = ? AND topic = ?`,
		seq, actor.TenantID, req.Topic); err != nil {
		return fmt.Errorf("create inbox deliveries: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit inbox publication: %w", err)
	}
	return nil
}

func (s *sqliteStore) subscribe(ctx context.Context, actor identity.Principal, req SubscribeRequest) (subscription, error) {
	sub := subscription{topic: req.Topic, owner: actor.SubjectID}
	err := s.db.QueryRowContext(ctx, `
INSERT INTO inbox_subscriptions (tenant_id, name, topic, workload_id) VALUES (?, ?, ?, ?)
ON CONFLICT (tenant_id, name) DO NOTHING RETURNING id`,
		actor.TenantID, req.SubscriptionID, req.Topic, actor.SubjectID).Scan(&sub.key)
	if errors.Is(err, sql.ErrNoRows) {
		return s.subscription(ctx, actor.TenantID, req.SubscriptionID)
	}
	if err != nil {
		return subscription{}, fmt.Errorf("create inbox subscription: %w", err)
	}
	return sub, nil
}

func (s *sqliteStore) subscription(ctx context.Context, tenantID, name string) (subscription, error) {
	var sub subscription
	err := s.db.QueryRowContext(ctx, `
SELECT id, topic, workload_id FROM inbox_subscriptions WHERE tenant_id = ? AND name = ?`, tenantID, name).
		Scan(&sub.key, &sub.topic, &sub.owner)
	if errors.Is(err, sql.ErrNoRows) {
		return subscription{}, ErrNotFound
	}
	if err != nil {
		return subscription{}, fmt.Errorf("find inbox subscription: %w", err)
	}
	return sub, nil
}

func (s *sqliteStore) claim(ctx context.Context, subscriptionKey int64, name string, clock func() time.Time, duration time.Duration) (Delivery, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Delivery{}, false, fmt.Errorf("begin inbox claim: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Sample the clock after obtaining the write lock, not while waiting behind
	// another writer. Claim and settlement then use the same expiry boundary.
	now := clock()
	var d Delivery
	err = tx.QueryRowContext(ctx, `
SELECT d.id, m.message_id, m.tenant_id, m.publisher_id, m.publisher_kind, m.payload,
       COALESCE(p.traceparent, '')
FROM inbox_deliveries AS d JOIN inbox_messages AS m ON m.sequence = d.message
LEFT JOIN inbox_publisher_traces AS p ON p.message = m.sequence
WHERE d.subscription = ? AND d.state = 'pending'
      AND (d.expires_seconds IS NULL OR (d.expires_seconds, d.expires_nanos) <= (?, ?))
ORDER BY d.message LIMIT 1`, subscriptionKey, now.Unix(), now.Nanosecond()).
		Scan(&d.DeliveryID, &d.MessageID, &d.Publisher.TenantID, &d.Publisher.SubjectID, &d.Publisher.Kind, &d.Payload, &d.PublisherTraceparent)
	if errors.Is(err, sql.ErrNoRows) {
		return Delivery{}, false, nil
	}
	if err != nil {
		return Delivery{}, false, fmt.Errorf("find eligible inbox delivery: %w", err)
	}

	d.SubscriptionID = name
	d.Token = rand.Text()
	d.ExpiresAt = now.Add(duration).UTC()
	if _, err := tx.ExecContext(ctx, `UPDATE inbox_deliveries SET token = ?, expires_seconds = ?, expires_nanos = ? WHERE id = ?`,
		d.Token, d.ExpiresAt.Unix(), d.ExpiresAt.Nanosecond(), d.DeliveryID); err != nil {
		return Delivery{}, false, fmt.Errorf("write inbox lease: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Delivery{}, false, fmt.Errorf("commit inbox claim: %w", err)
	}
	return d, true, nil
}

func (s *sqliteStore) settle(ctx context.Context, subscriptionKey int64, lease Lease, state, reason string, clock func() time.Time) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin inbox settlement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	now := clock()
	var result string
	// Revoke a matching expired token before reporting it stale: wall time
	// can move backwards before a consumer retries settlement.
	err = tx.QueryRowContext(ctx, `
UPDATE inbox_deliveries
SET (state, reason) = (CASE WHEN (expires_seconds, expires_nanos) > (?, ?) THEN ? ELSE state END,
                       CASE WHEN (expires_seconds, expires_nanos) > (?, ?) THEN ? ELSE reason END),
    token = NULL, expires_seconds = NULL, expires_nanos = NULL
WHERE subscription = ? AND id = ? AND state = 'pending' AND token = ?
RETURNING state`, now.Unix(), now.Nanosecond(), state, now.Unix(), now.Nanosecond(), reason,
		subscriptionKey, lease.DeliveryID, lease.Token).Scan(&result)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return fmt.Errorf("write inbox settlement: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit inbox settlement: %w", err)
	}
	if result == "pending" {
		return ErrStaleLease
	}
	return nil
}
