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
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

//go:embed mysql.sql
var mysqlSchema string

//go:embed postgres.sql
var postgresSchema string

const postgresPublicationIndex = `CREATE INDEX inbox_publication_deliveries ON inbox_deliveries (message_seq, id);`

const postgresPublicationIndexExists = `SELECT EXISTS (
	SELECT 1 FROM pg_catalog.pg_indexes WHERE schemaname = pg_catalog.current_schema()
	AND tablename = 'inbox_deliveries' AND indexname = 'inbox_publication_deliveries'
)`

const postgresInitLock = `SELECT pg_advisory_xact_lock(1933787456, 1)`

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
	return initializeServerStore(ctx, driver, db, false)
}

func OpenInstalledServer(ctx context.Context, connector serverdb.Connector) (*ServerStore, error) {
	db, err := connector.Open(ctx)
	if err != nil {
		return nil, err
	}
	return initializeServerStore(ctx, connector.Driver(), db, true)
}

func initializeServerStore(ctx context.Context, driver string, db *sql.DB, installed bool) (*ServerStore, error) {
	s := &ServerStore{db: db, dialect: mysql}
	if driver == "postgres" {
		s.dialect = postgres
	}
	if err := s.initSchema(ctx, driver, installed); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize inbox database: %w", err)
	}
	if s.dialect == postgres {
		if err := ensurePublicationIndex(ctx, db, postgresPublicationIndexExists, postgresPublicationIndex, postgresInitLock); err != nil {
			return nil, errors.Join(fmt.Errorf("initialize inbox publication index: %w", err), db.Close())
		}
	}
	return s, nil
}

func (s *ServerStore) Close() error { return s.db.Close() }

func (s *ServerStore) initSchema(ctx context.Context, driver string, installed bool) error {
	schema := mysqlSchema
	if s.dialect == postgres {
		schema = postgresSchema + postgresPublicationIndex
	}
	init := func(conn schemainit.Conn) error {
		for statement := range strings.SplitSeq(schema, ";") {
			if statement = strings.TrimSpace(statement); statement != "" {
				if _, err := conn.ExecContext(ctx, statement); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if installed {
		return schemainit.InitInstalledServer(ctx, s.db, driver, "inbox", "inbox", postgresInitLock, nil, init)
	}
	return schemainit.InitServer(ctx, s.db, driver, "inbox", postgresInitLock, init)
}

func ensurePublicationIndex(ctx context.Context, db *sql.DB, existsSQL, createSQL, lockSQL string) error {
	var exists bool
	if err := db.QueryRowContext(ctx, existsSQL).Scan(&exists); err != nil || exists {
		return err
	}
	var options *sql.TxOptions
	if lockSQL != "" {
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	// SQLite's pool uses BEGIN IMMEDIATE. PostgreSQL takes the same advisory
	// lock as role initialization before rechecking and building the index.
	tx, err := db.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if lockSQL != "" {
		if _, err := tx.ExecContext(ctx, lockSQL); err != nil {
			return err
		}
	}
	if err := tx.QueryRowContext(ctx, existsSQL).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, createSQL); err != nil {
			return err
		}
	}
	return tx.Commit()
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
	ensureNamespaceSQL = [2]string{
		`INSERT INTO inbox_namespaces (namespace_key, namespace_id) VALUES (?, ?) ON DUPLICATE KEY UPDATE id = id`,
		`INSERT INTO inbox_namespaces (namespace_key, namespace_id) VALUES ($1, $2) ON CONFLICT (namespace_key) DO NOTHING`,
	}
	lockNamespaceSQL = statement(`SELECT id FROM inbox_namespaces WHERE namespace_key = ? AND namespace_id = ? FOR UPDATE`)
	matchMessageSQL  = statement(`SELECT message_id = ? AND topic = ? AND publisher_id = ? AND publisher_kind = ? AND payload = ?
FROM inbox_messages WHERE namespace = ? AND message_key = ?`)
	insertMessageSQL = statement(`INSERT INTO inbox_messages (namespace, message_key, message_id, topic, publisher_id, publisher_kind, payload, traceparent)
SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM inbox_messages WHERE namespace = ? AND message_key = ?)`)
	fanoutSQL = statement(`INSERT INTO inbox_deliveries (subscription_id, message_seq)
SELECT s.id, m.seq FROM inbox_subscriptions s JOIN inbox_messages m ON m.namespace = s.namespace
WHERE m.namespace = ? AND m.message_key = ? AND s.topic_key = ? AND s.topic = ?`)
	findSubSQL   = statement(`SELECT name, workload_id, topic FROM inbox_subscriptions WHERE namespace = ? AND name_key = ?`)
	insertSubSQL = statement(`INSERT INTO inbox_subscriptions (namespace, name_key, name, topic_key, topic, workload_id) VALUES (?, ?, ?, ?, ?, ?)`)
	lockSubSQL   = statement(`SELECT id, workload_id FROM inbox_subscriptions WHERE
 namespace = (SELECT id FROM inbox_namespaces WHERE namespace_key = ? AND namespace_id = ?) AND name_key = ? AND name = ? FOR UPDATE`)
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

// Serialize publication order and subscription registration within a namespace.
// A replay therefore neither misses an original recipient nor reaches a late one.
func (s *ServerStore) lockNamespace(ctx context.Context, tx *sql.Tx, namespace string) (int64, error) {
	key, value := lookupKey(namespace), []byte(namespace)
	var id int64
	lock := func() error { return tx.QueryRowContext(ctx, lockNamespaceSQL[s.dialect], key, value).Scan(&id) }
	if err := lock(); !errors.Is(err, sql.ErrNoRows) {
		return id, err
	}
	if _, err := tx.ExecContext(ctx, ensureNamespaceSQL[s.dialect], key, value); err != nil {
		return 0, err
	}
	err := lock()
	return id, err
}

func (s *ServerStore) Publish(ctx context.Context, actor identity.Actor, req PublishRequest) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	namespace, err := s.lockNamespace(ctx, tx, actor.Namespace)
	if err != nil {
		return fmt.Errorf("lock inbox publication namespace: %w", err)
	}
	key := lookupKey(req.MessageID)
	msgID, topic, publisher := []byte(req.MessageID), []byte(req.Topic), []byte(actor.SubjectID)
	payload := req.Payload
	if payload == nil {
		payload = []byte{}
	}
	result, err := tx.ExecContext(ctx, insertMessageSQL[s.dialect], namespace, key, msgID, topic, publisher, actor.Kind, payload, req.PublisherTraceparent, namespace, key)
	if err != nil {
		return fmt.Errorf("store inbox publication: %w", err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 0 {
		var matches bool
		err := tx.QueryRowContext(ctx, matchMessageSQL[s.dialect], msgID, topic, publisher, actor.Kind, payload, namespace, key).Scan(&matches)
		if err != nil {
			return err
		}
		if !matches {
			return ErrConflict
		}
		return nil
	}
	if _, err := tx.ExecContext(ctx, fanoutSQL[s.dialect], namespace, key, lookupKey(req.Topic), topic); err != nil {
		return fmt.Errorf("fan out inbox publication: %w", err)
	}
	return tx.Commit()
}

func (s *ServerStore) Subscribe(ctx context.Context, actor identity.Actor, req SubscribeRequest) error {
	tx, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	namespace, err := s.lockNamespace(ctx, tx, actor.Namespace)
	if err != nil {
		return fmt.Errorf("lock inbox subscription namespace: %w", err)
	}
	key := lookupKey(req.SubscriptionID)
	var name, owner, topic string
	err = tx.QueryRowContext(ctx, findSubSQL[s.dialect], namespace, key).Scan(&name, &owner, &topic)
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
	if _, err := tx.ExecContext(ctx, insertSubSQL[s.dialect], namespace, key, []byte(req.SubscriptionID), lookupKey(req.Topic), []byte(req.Topic), []byte(actor.SubjectID)); err != nil {
		return fmt.Errorf("store inbox subscription: %w", err)
	}
	return tx.Commit()
}

// Claims and settlements take the same subscription lock, then read the shared
// database clock. A waiter cannot act on a lease using a pre-lock timestamp.
func (s *ServerStore) lockSubscription(ctx context.Context, tx *sql.Tx, actor identity.Actor, name string) (int64, error) {
	var sub int64
	var owner string
	err := tx.QueryRowContext(ctx, lockSubSQL[s.dialect], lookupKey(actor.Namespace), []byte(actor.Namespace), lookupKey(name), []byte(name)).Scan(&sub, &owner)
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

func (s *ServerStore) Claim(ctx context.Context, actor identity.Actor, name string, duration time.Duration) (Delivery, bool, error) {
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
	d.Namespace = actor.Namespace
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

func (s *ServerStore) Ack(ctx context.Context, actor identity.Actor, lease Lease) error {
	return s.settle(ctx, actor, lease, "acked", "")
}

func (s *ServerStore) Reject(ctx context.Context, actor identity.Actor, lease Lease, reason string) error {
	return s.settle(ctx, actor, lease, "rejected", reason)
}

func (s *ServerStore) settle(ctx context.Context, actor identity.Actor, lease Lease, state, reason string) error {
	if lease.Namespace != actor.Namespace {
		return ErrPermissionDenied
	}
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
