package inbox

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

//go:embed mysql.sql
var mysqlSchema string

//go:embed postgres.sql
var postgresSchema string

type dialect int

const (
	mysql dialect = iota
	postgres
)

type ServerStore struct {
	db *sql.DB
	dialect
}

func OpenServerStore(ctx context.Context, driver, dsn string) (*ServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	s := &ServerStore{db: db, dialect: mysql}
	if driver == "postgres" {
		s.dialect = postgres
	}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize inbox database: %w", err)
	}
	return s, nil
}

func (s *ServerStore) Close() error { return s.db.Close() }

func (s *ServerStore) migrate(ctx context.Context) error {
	schema := mysqlSchema
	exec := s.db.ExecContext
	var tx *sql.Tx
	if s.dialect == postgres {
		var err error
		tx, err = s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		// CREATE TABLE IF NOT EXISTS alone races on PostgreSQL's type catalog.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(1933787456, 1)`); err != nil {
			return err
		}
		exec, schema = tx.ExecContext, postgresSchema
	}
	// MySQL DDL commits implicitly. Each statement installs a whole table
	// including its indexes, so an interrupted migration can resume on open.
	for statement := range strings.SplitSeq(schema, ";") {
		if statement = strings.TrimSpace(statement); statement != "" {
			if _, err := exec(ctx, statement); err != nil {
				return err
			}
		}
	}
	if tx != nil {
		return tx.Commit()
	}
	return nil
}

// Bind constant SQL once, keeping dialect details out of the transaction logic.
func statement(q string) [2]string {
	original := q
	var pg strings.Builder
	for i := 1; ; i++ {
		prefix, rest, found := strings.Cut(q, "?")
		pg.WriteString(prefix)
		if !found {
			break
		}
		pg.WriteByte('$')
		pg.WriteString(strconv.Itoa(i))
		q = rest
	}
	return [2]string{original, pg.String()}
}

var (
	ensureTenantSQL = [2]string{
		`INSERT INTO inbox_tenants (tenant_key, tenant_id) VALUES (?, ?) ON DUPLICATE KEY UPDATE id = id`,
		`INSERT INTO inbox_tenants (tenant_key, tenant_id) VALUES ($1, $2) ON CONFLICT (tenant_key) DO NOTHING`,
	}
	lockTenantSQL   = statement(`SELECT id FROM inbox_tenants WHERE tenant_key = ? AND tenant_id = ? FOR UPDATE`)
	matchMessageSQL = statement(`SELECT message_id = ? AND topic = ? AND publisher_id = ? AND publisher_kind = ? AND payload = ?
FROM inbox_messages WHERE tenant = ? AND message_key = ?`)
	insertMessageSQL = statement(`INSERT INTO inbox_messages (tenant, message_key, message_id, topic, publisher_id, publisher_kind, payload, traceparent)
SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM inbox_messages WHERE tenant = ? AND message_key = ?)`)
	fanoutSQL = statement(`INSERT INTO inbox_deliveries (subscription_id, message_seq)
SELECT s.id, m.seq FROM inbox_subscriptions s JOIN inbox_messages m ON m.tenant = s.tenant
WHERE m.tenant = ? AND m.message_key = ? AND s.topic_key = ? AND s.topic = ?`)
	findSubSQL   = statement(`SELECT name, workload_id, topic FROM inbox_subscriptions WHERE tenant = ? AND name_key = ?`)
	insertSubSQL = statement(`INSERT INTO inbox_subscriptions (tenant, name_key, name, topic_key, topic, workload_id) VALUES (?, ?, ?, ?, ?, ?)`)
	lockSubSQL   = statement(`SELECT id, workload_id FROM inbox_subscriptions WHERE
 tenant = (SELECT id FROM inbox_tenants WHERE tenant_key = ? AND tenant_id = ?) AND name_key = ? AND name = ? FOR UPDATE`)
	clockSQL = [2]string{
		`SELECT TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6))`,
		`SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint`,
	}
	claimSQL = statement(`SELECT d.id, m.message_id, m.publisher_id, m.publisher_kind, m.payload, m.traceparent
FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq
WHERE d.subscription_id = ? AND d.state = 'pending'
  AND (d.expires_seconds IS NULL OR (d.expires_seconds, d.expires_nanos) <= (?, ?))
ORDER BY d.message_seq LIMIT 1`)
	leaseSQL        = statement(`UPDATE inbox_deliveries SET token = ?, expires_seconds = ?, expires_nanos = ? WHERE id = ?`)
	currentLeaseSQL = statement(`SELECT expires_seconds, expires_nanos FROM inbox_deliveries
WHERE subscription_id = ? AND id = ? AND token = ? AND state = 'pending'`)
	settleSQL = statement(`UPDATE inbox_deliveries SET state = ?, reason = ?, token = NULL, expires_seconds = NULL, expires_nanos = NULL WHERE id = ?`)
)

// Fixed-size lookup keys fit both engines' indexes; comparisons and owner
// checks use the original bytes, independent of collation or identifier length.
func lookupKey(value string) []byte {
	sum := sha256.Sum256([]byte(value))
	return sum[:]
}

func (s *ServerStore) begin(ctx context.Context) (*sql.Tx, error) {
	return s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

// Serialize publication order and subscription registration within a tenant.
// A replay therefore neither misses an original recipient nor reaches a late one.
func (s *ServerStore) lockTenant(ctx context.Context, tx *sql.Tx, tenant string) (int64, error) {
	key, value := lookupKey(tenant), []byte(tenant)
	var id int64
	lock := func() error { return tx.QueryRowContext(ctx, lockTenantSQL[s.dialect], key, value).Scan(&id) }
	if err := lock(); !errors.Is(err, sql.ErrNoRows) {
		return id, err
	}
	if _, err := tx.ExecContext(ctx, ensureTenantSQL[s.dialect], key, value); err != nil {
		return 0, err
	}
	err := lock()
	return id, err
}

func (s *ServerStore) Publish(ctx context.Context, actor identity.Principal, req PublishRequest) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	tenant, err := s.lockTenant(ctx, tx, actor.TenantID)
	if err != nil {
		return fmt.Errorf("lock inbox publication tenant: %w", err)
	}
	key := lookupKey(req.MessageID)
	msgID, topic, publisher := []byte(req.MessageID), []byte(req.Topic), []byte(actor.SubjectID)
	payload := req.Payload
	if payload == nil {
		payload = []byte{}
	}
	result, err := tx.ExecContext(ctx, insertMessageSQL[s.dialect], tenant, key, msgID, topic, publisher, actor.Kind, payload, req.PublisherTraceparent, tenant, key)
	if err != nil {
		return fmt.Errorf("store inbox publication: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 0 {
		var matches bool
		err := tx.QueryRowContext(ctx, matchMessageSQL[s.dialect], msgID, topic, publisher, actor.Kind, payload, tenant, key).Scan(&matches)
		if err != nil {
			return err
		}
		if !matches {
			return ErrConflict
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx, fanoutSQL[s.dialect], tenant, key, lookupKey(req.Topic), topic); err != nil {
		return fmt.Errorf("fan out inbox publication: %w", err)
	}
	return tx.Commit()
}

func (s *ServerStore) Subscribe(ctx context.Context, actor identity.Principal, req SubscribeRequest) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	tenant, err := s.lockTenant(ctx, tx, actor.TenantID)
	if err != nil {
		return fmt.Errorf("lock inbox subscription tenant: %w", err)
	}
	key := lookupKey(req.SubscriptionID)
	var name, owner, topic string
	err = tx.QueryRowContext(ctx, findSubSQL[s.dialect], tenant, key).Scan(&name, &owner, &topic)
	switch {
	case err == nil:
		if owner != actor.SubjectID {
			return ErrPermissionDenied
		}
		if name != req.SubscriptionID || topic != req.Topic {
			return ErrConflict
		}
		return nil
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}
	if _, err := tx.ExecContext(ctx, insertSubSQL[s.dialect], tenant, key, []byte(req.SubscriptionID), lookupKey(req.Topic), []byte(req.Topic), []byte(actor.SubjectID)); err != nil {
		return fmt.Errorf("store inbox subscription: %w", err)
	}
	return tx.Commit()
}

// Claims and settlements take the same subscription lock, then read the shared
// database clock. A waiter cannot act on a lease using a pre-lock timestamp.
func (s *ServerStore) lockSubscription(ctx context.Context, tx *sql.Tx, actor identity.Principal, name string) (int64, error) {
	var sub int64
	var owner string
	err := tx.QueryRowContext(ctx, lockSubSQL[s.dialect], lookupKey(actor.TenantID), []byte(actor.TenantID), lookupKey(name), []byte(name)).Scan(&sub, &owner)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	if owner != actor.SubjectID {
		return 0, ErrPermissionDenied
	}
	return sub, nil
}

func (s *ServerStore) now(ctx context.Context, tx *sql.Tx) (time.Time, error) {
	var micros int64
	err := tx.QueryRowContext(ctx, clockSQL[s.dialect]).Scan(&micros)
	return time.UnixMicro(micros).UTC(), err
}

func (s *ServerStore) Claim(ctx context.Context, actor identity.Principal, name string, duration time.Duration) (Delivery, bool, error) {
	tx, err := s.begin(ctx)
	if err != nil {
		return Delivery{}, false, err
	}
	defer func() { _ = tx.Rollback() }()
	sub, err := s.lockSubscription(ctx, tx, actor, name)
	if err != nil {
		return Delivery{}, false, err
	}
	now, err := s.now(ctx, tx)
	if err != nil {
		return Delivery{}, false, err
	}
	var d Delivery
	err = tx.QueryRowContext(ctx, claimSQL[s.dialect], sub, now.Unix(), now.Nanosecond()).Scan(
		&d.DeliveryID, &d.MessageID, &d.Publisher.SubjectID, &d.Publisher.Kind, &d.Payload, &d.PublisherTraceparent)
	if errors.Is(err, sql.ErrNoRows) {
		return Delivery{}, false, nil
	}
	if err != nil {
		return Delivery{}, false, fmt.Errorf("find eligible inbox delivery: %w", err)
	}
	d.Publisher.TenantID = actor.TenantID
	d.SubscriptionID = name
	d.Token = rand.Text()
	d.ExpiresAt = now.Add(duration)
	if _, err := tx.ExecContext(ctx, leaseSQL[s.dialect], []byte(d.Token), d.ExpiresAt.Unix(), d.ExpiresAt.Nanosecond(), []byte(d.DeliveryID)); err != nil {
		return Delivery{}, false, fmt.Errorf("write inbox lease: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return Delivery{}, false, err
	}
	return d, true, nil
}

func (s *ServerStore) Ack(ctx context.Context, actor identity.Principal, lease Lease) error {
	return s.settle(ctx, actor, lease, "acked", "")
}

func (s *ServerStore) Reject(ctx context.Context, actor identity.Principal, lease Lease, reason string) error {
	return s.settle(ctx, actor, lease, "rejected", reason)
}

func (s *ServerStore) settle(ctx context.Context, actor identity.Principal, lease Lease, state, reason string) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	sub, err := s.lockSubscription(ctx, tx, actor, lease.SubscriptionID)
	if err != nil {
		return err
	}
	if lease.DeliveryID == "" || lease.Token == "" {
		return ErrInvalidArgument
	}
	var seconds, nanos int64
	err = tx.QueryRowContext(ctx, currentLeaseSQL[s.dialect], sub, []byte(lease.DeliveryID), []byte(lease.Token)).Scan(&seconds, &nanos)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStaleLease
	}
	if err != nil {
		return err
	}
	now, err := s.now(ctx, tx)
	if err != nil {
		return err
	}
	var note []byte
	if now.Before(time.Unix(seconds, nanos)) {
		note = []byte(reason)
	} else {
		// Revoke before returning stale, including if the database clock is later reset.
		state = "pending"
	}
	if _, err := tx.ExecContext(ctx, settleSQL[s.dialect], state, note, []byte(lease.DeliveryID)); err != nil {
		return fmt.Errorf("write inbox settlement: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if state == "pending" {
		return ErrStaleLease
	}
	return nil
}
