package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

type ServerStore struct {
	db *sql.DB
	inspection
}

var _ inbox.Store = (*ServerStore)(nil)

func OpenServerStore(ctx context.Context, driver, dsn string) (*ServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	return initializeServerStore(ctx, driver, db)
}

func OpenInstalledServer(ctx context.Context, connector serverdb.Connector) (*ServerStore, error) {
	db, err := connector.Open(ctx)
	if err != nil {
		return nil, err
	}
	return initializeServerStore(ctx, connector.Driver(), db)
}

func initializeServerStore(ctx context.Context, driver string, db *sql.DB) (*ServerStore, error) {
	if err := initializeServerSchema(ctx, driver, db); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize inbox database: %w", err), db.Close())
	}
	store := &ServerStore{db: db}
	if driver == "postgres" {
		store.postgres = postgresgen.New(db)
	} else {
		store.mysql = mysqlgen.New(db)
	}
	return store, nil
}

func (s *ServerStore) Close() error { return s.db.Close() }

func (s *ServerStore) begin(ctx context.Context) (*sql.Tx, serverQueries, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, serverQueries{}, err
	}
	if s.postgres != nil {
		return tx, serverQueries{postgres: s.postgres.WithTx(tx)}, nil
	}
	return tx, serverQueries{mysql: s.mysql.WithTx(tx)}, nil
}

// Fixed-size lookup keys fit both engines' indexes; comparisons and owner
// checks use the original bytes, independent of collation or identifier length.
func lookupKey(value string) []byte {
	sum := sha256.Sum256([]byte(value))
	return sum[:]
}

// Serialize publication order and subscription registration within a namespace.
// A replay therefore neither misses an original recipient nor reaches a late one.
func lockNamespace(ctx context.Context, q serverQueries, namespace string) (int64, error) {
	params := postgresgen.LockNamespaceParams{NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace)}
	id, err := q.lockNamespace(ctx, params)
	if !errors.Is(err, sql.ErrNoRows) {
		return id, err
	}
	if err := q.ensureNamespace(ctx, params); err != nil {
		return 0, err
	}
	return q.lockNamespace(ctx, params)
}

func (s *ServerStore) Publish(ctx context.Context, actor identity.Actor, req inbox.PublishRequest) error {
	tx, q, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	namespace, err := lockNamespace(ctx, q, actor.Namespace)
	if err != nil {
		return fmt.Errorf("lock inbox publication namespace: %w", err)
	}
	message := postgresgen.InsertMessageParams{
		Namespace: namespace, MessageKey: lookupKey(req.MessageID), MessageID: []byte(req.MessageID),
		Topic: []byte(req.Topic), PublisherID: []byte(actor.SubjectID), PublisherKind: string(actor.Kind),
		Payload: publicationPayload(req.Payload), Traceparent: req.PublisherTraceparent,
	}
	inserted, err := q.insertMessage(ctx, message)
	if err != nil {
		return fmt.Errorf("store inbox publication: %w", err)
	}
	if inserted == 0 {
		matches, err := q.matchMessage(ctx, postgresgen.MatchMessageParams{
			MessageID: message.MessageID, Topic: message.Topic, PublisherID: message.PublisherID,
			PublisherKind: message.PublisherKind, Payload: message.Payload, Namespace: namespace, MessageKey: message.MessageKey,
		})
		if err != nil {
			return err
		}
		if matches == 0 {
			return inbox.ErrConflict
		}
		return nil
	}
	if err := q.fanOut(ctx, postgresgen.FanOutParams{
		Namespace: namespace, MessageKey: message.MessageKey, TopicKey: lookupKey(req.Topic), Topic: message.Topic,
	}); err != nil {
		return fmt.Errorf("fan out inbox publication: %w", err)
	}
	return tx.Commit()
}

func (s *ServerStore) Subscribe(ctx context.Context, actor identity.Actor, req inbox.SubscribeRequest) error {
	tx, q, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	namespace, err := lockNamespace(ctx, q, actor.Namespace)
	if err != nil {
		return fmt.Errorf("lock inbox subscription namespace: %w", err)
	}
	key := lookupKey(req.SubscriptionID)
	row, err := q.findSubscription(ctx, postgresgen.FindSubscriptionParams{Namespace: namespace, NameKey: key})
	switch {
	case err == nil:
		if string(row.WorkloadID) != actor.SubjectID {
			return inbox.ErrPermissionDenied
		}
		if string(row.Name) != req.SubscriptionID || string(row.Topic) != req.Topic {
			return inbox.ErrConflict
		}
		return nil
	case !errors.Is(err, sql.ErrNoRows):
		return err
	}
	if err := q.insertSubscription(ctx, postgresgen.InsertSubscriptionParams{
		Namespace: namespace, NameKey: key, Name: []byte(req.SubscriptionID),
		TopicKey: lookupKey(req.Topic), Topic: []byte(req.Topic), WorkloadID: []byte(actor.SubjectID),
	}); err != nil {
		return fmt.Errorf("store inbox subscription: %w", err)
	}
	return tx.Commit()
}

func subscriptionLookup(namespace, name string) postgresgen.LockSubscriptionParams {
	return postgresgen.LockSubscriptionParams{
		NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace), NameKey: lookupKey(name), Name: []byte(name),
	}
}

func authorizeServerSubscription(err error, workloadID []byte, owner string) error {
	if errors.Is(err, sql.ErrNoRows) {
		return inbox.ErrNotFound
	}
	if err != nil {
		return err
	}
	if string(workloadID) != owner {
		return inbox.ErrPermissionDenied
	}
	return nil
}

func lockSubscription(ctx context.Context, q serverQueries, key postgresgen.LockSubscriptionParams, owner string) (int64, error) {
	row, err := q.lockSubscription(ctx, key)
	return row.ID, authorizeServerSubscription(err, row.WorkloadID, owner)
}

func (s *ServerStore) Claim(ctx context.Context, actor identity.Actor, name string, duration time.Duration) (inbox.Delivery, bool, error) {
	key := subscriptionLookup(actor.Namespace, name)
	read := serverQueries{postgres: s.postgres, mysql: s.mysql}
	probe, err := read.probeClaim(ctx, postgresgen.ProbeClaimParams{
		WorkloadID: []byte(actor.SubjectID), NamespaceKey: key.NamespaceKey, NamespaceID: key.NamespaceID, NameKey: key.NameKey, Name: key.Name,
	})
	if err := authorizeServerSubscription(err, probe.WorkloadID, actor.SubjectID); err != nil {
		return inbox.Delivery{}, false, err
	}
	if !probe.Eligible {
		return inbox.Delivery{}, false, nil
	}

	// A positive probe is advisory; reauthorize and select under the settlement lock.
	tx, q, err := s.begin(ctx)
	if err != nil {
		return inbox.Delivery{}, false, err
	}
	defer func() { _ = tx.Rollback() }()
	sub, err := lockSubscription(ctx, q, key, actor.SubjectID)
	if err != nil {
		return inbox.Delivery{}, false, err
	}
	// Read the database clock only after taking the same lock as settlement.
	now, err := q.now(ctx)
	if err != nil {
		return inbox.Delivery{}, false, err
	}
	row, err := q.claim(ctx, sub, now)
	if errors.Is(err, sql.ErrNoRows) {
		return inbox.Delivery{}, false, nil
	}
	if err != nil {
		return inbox.Delivery{}, false, fmt.Errorf("find eligible inbox delivery: %w", err)
	}
	delivery := newDelivery(actor.Namespace, name, string(row.ID), string(row.MessageID), string(row.PublisherID), row.PublisherKind, row.Payload, row.Traceparent, now.Add(duration))
	if err := q.writeLease(ctx, row.ID, delivery.Token, delivery.ExpiresAt); err != nil {
		return inbox.Delivery{}, false, fmt.Errorf("write inbox lease: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return inbox.Delivery{}, false, err
	}
	return delivery, true, nil
}

func (s *ServerStore) Ack(ctx context.Context, actor identity.Actor, lease inbox.Lease) error {
	return s.settle(ctx, actor, lease, "acked", "")
}

func (s *ServerStore) Reject(ctx context.Context, actor identity.Actor, lease inbox.Lease, reason string) error {
	return s.settle(ctx, actor, lease, "rejected", reason)
}

func (s *ServerStore) settle(ctx context.Context, actor identity.Actor, lease inbox.Lease, state, reason string) error {
	if lease.Namespace != actor.Namespace {
		return inbox.ErrPermissionDenied
	}
	tx, q, err := s.begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	sub, err := lockSubscription(ctx, q, subscriptionLookup(actor.Namespace, lease.SubscriptionID), actor.SubjectID)
	if err != nil {
		return err
	}
	if lease.DeliveryID == "" || lease.Token == "" {
		return inbox.ErrInvalidArgument
	}
	id := []byte(lease.DeliveryID)
	expiresAt, err := q.currentLease(ctx, sub, id, lease.Token)
	if errors.Is(err, sql.ErrNoRows) {
		return inbox.ErrStaleLease
	}
	if err != nil {
		return err
	}
	now, err := q.now(ctx)
	if err != nil {
		return err
	}
	stale := !now.Before(expiresAt)
	if stale {
		// Revoke before returning stale, including if the database clock is later reset.
		state = "pending"
	}
	if err := q.settle(ctx, id, state, reason, stale); err != nil {
		return fmt.Errorf("write inbox settlement: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if stale {
		return inbox.ErrStaleLease
	}
	return nil
}

func newDelivery(namespace, subscription, id, message, publisher, kind string, payload []byte, trace string, expires time.Time) inbox.Delivery {
	return inbox.Delivery{
		Lease:     inbox.Lease{Namespace: namespace, SubscriptionID: subscription, DeliveryID: id, Token: rand.Text(), ExpiresAt: expires.UTC()},
		MessageID: message, Publisher: identity.Principal{SubjectID: publisher, Kind: identity.Kind(kind)},
		Payload: payload, PublisherTraceparent: trace,
	}
}

func publicationPayload(payload []byte) []byte {
	if payload == nil {
		return []byte{}
	}
	return payload
}

func presentText(s string) sql.NullString { return sql.NullString{String: s, Valid: true} }

func leaseSeconds(t time.Time) sql.NullInt64 { return sql.NullInt64{Int64: t.Unix(), Valid: true} }
