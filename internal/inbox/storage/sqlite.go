package storage

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

type SQLiteStore struct {
	db  *sql.DB
	now func() time.Time
	inspection
}

var _ inbox.Store = (*SQLiteStore)(nil)

//go:embed sql/sqlite/claim_indexes.sql
var sqliteClaimIndexes string

func OpenSQLite(ctx context.Context, path string) (*SQLiteStore, error) {
	if path == "" || path == ":memory:" {
		return nil, inbox.ErrInvalidArgument
	}
	db, err := schemainit.OpenValidatedSQLite(ctx, path, "inbox", sqliteSchema+"\n"+sqliteClaimIndexes, validateSQLite)
	if err != nil {
		return nil, fmt.Errorf("initialize inbox database: %w", err)
	}
	if err := ensureSQLiteClaimIndexes(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("install inbox claim indexes: %w", err)
	}
	return &SQLiteStore{db: db, now: time.Now, inspection: inspection{sqlite: sqlitegen.New(db)}}, nil
}

func ensureSQLiteClaimIndexes(ctx context.Context, db *sql.DB) error {
	if ready, err := validateSQLiteClaimIndexes(ctx, db); err != nil || ready {
		return err
	}

	// Install both indexes atomically on an already validated database.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, sqliteClaimIndexes); err != nil {
		return err
	}
	if ready, err := validateSQLiteClaimIndexes(ctx, tx); err != nil || !ready {
		if err != nil {
			return err
		}
		return schemainit.ErrIncompatible
	}
	return tx.Commit()
}

func validateSQLiteClaimIndexes(ctx context.Context, conn schemainit.Conn) (bool, error) {
	const catalog = `SELECT name, sql FROM main.sqlite_schema WHERE type = 'index'
		AND name COLLATE NOCASE IN ('inbox_claim_unleased', 'inbox_claim_expired')`
	rows, err := conn.QueryContext(ctx, catalog)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	normalize := func(sql string) string { return strings.Join(strings.Fields(sql), " ") }
	var count int
	for rows.Next() {
		var name, definition string
		if err := rows.Scan(&name, &definition); err != nil {
			return false, err
		}
		// SQLite strips IF NOT EXISTS when it stores the definition.
		prefix := "CREATE INDEX IF NOT EXISTS " + name + " "
		valid := false
		for statement := range strings.SplitSeq(sqliteClaimIndexes, ";") {
			if suffix, ok := strings.CutPrefix(strings.TrimSpace(statement), prefix); ok {
				valid = normalize(definition) == normalize("CREATE INDEX "+name+" "+suffix)
				break
			}
		}
		if !valid {
			return false, fmt.Errorf("inbox SQLite index %s does not match the current schema: %w", name, schemainit.ErrIncompatible)
		}
		count++
	}
	return count == 2, rows.Err()
}

func (s *SQLiteStore) Close() error { return s.db.Close() }

func (s *SQLiteStore) Publish(ctx context.Context, actor identity.Actor, req inbox.PublishRequest) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin inbox publication: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	q := s.sqlite.WithTx(tx)

	message := sqlitegen.InsertMessageParams{
		Namespace: actor.Namespace, MessageID: req.MessageID, Topic: req.Topic, PublisherID: actor.SubjectID,
		PublisherKind: string(actor.Kind), Payload: publicationPayload(req.Payload),
	}
	seq, err := q.InsertMessage(ctx, message)
	if errors.Is(err, sql.ErrNoRows) {
		matches, err := q.MatchMessage(ctx, sqlitegen.MatchMessageParams(message))
		if err != nil {
			return fmt.Errorf("check inbox publication identity: %w", err)
		}
		if matches == 0 {
			return inbox.ErrConflict
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("store inbox message: %w", err)
	}
	if req.PublisherTraceparent != "" {
		if err := q.InsertTrace(ctx, sqlitegen.InsertTraceParams{Message: seq, Traceparent: req.PublisherTraceparent}); err != nil {
			return fmt.Errorf("store inbox publisher traceparent: %w", err)
		}
	}
	if err := q.FanOut(ctx, sqlitegen.FanOutParams{Message: seq, Namespace: actor.Namespace, Topic: req.Topic}); err != nil {
		return fmt.Errorf("create inbox deliveries: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit inbox publication: %w", err)
	}
	return nil
}

func (s *SQLiteStore) Subscribe(ctx context.Context, actor identity.Actor, req inbox.SubscribeRequest) error {
	inserted, err := s.sqlite.InsertSubscription(ctx, sqlitegen.InsertSubscriptionParams{
		Namespace: actor.Namespace, Name: req.SubscriptionID, Topic: req.Topic, WorkloadID: actor.SubjectID,
	})
	if err != nil {
		return fmt.Errorf("create inbox subscription: %w", err)
	}
	if inserted != 0 {
		return nil
	}
	sub, err := ownedSQLiteSubscription(ctx, s.sqlite, actor, req.SubscriptionID)
	if err != nil {
		return err
	}
	if sub.Topic != req.Topic {
		return inbox.ErrConflict
	}
	return nil
}

func ownedSQLiteSubscription(ctx context.Context, q *sqlitegen.Queries, actor identity.Actor, name string) (sqlitegen.FindSubscriptionRow, error) {
	sub, err := q.FindSubscription(ctx, sqlitegen.FindSubscriptionParams{Namespace: actor.Namespace, Name: name})
	if errors.Is(err, sql.ErrNoRows) {
		return sub, inbox.ErrNotFound
	}
	if err != nil {
		return sub, fmt.Errorf("find inbox subscription: %w", err)
	}
	if sub.WorkloadID != actor.SubjectID {
		return sub, inbox.ErrPermissionDenied
	}
	return sub, nil
}

func (s *SQLiteStore) Claim(ctx context.Context, actor identity.Actor, name string, duration time.Duration) (inbox.Delivery, bool, error) {
	probeTime := s.now()
	// Bare tuple parameters let SQLite seek through both expiry columns.
	probe, err := s.sqlite.ProbeClaim(ctx, sqlitegen.ProbeClaimParams{
		WorkloadID: actor.SubjectID, Namespace: actor.Namespace, Name: name,
		NowSeconds: leaseSeconds(probeTime), NowNanos: sql.NullInt64{Int64: int64(probeTime.Nanosecond()), Valid: true},
	})
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return inbox.Delivery{}, false, inbox.ErrNotFound
	case err != nil:
		return inbox.Delivery{}, false, fmt.Errorf("probe inbox claim: %w", err)
	case probe.WorkloadID != actor.SubjectID:
		return inbox.Delivery{}, false, inbox.ErrPermissionDenied
	case probe.Eligible == 0:
		return inbox.Delivery{}, false, nil
	}

	// A positive probe is advisory; reauthorize and select under the write lock.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return inbox.Delivery{}, false, fmt.Errorf("begin inbox claim: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	q := s.sqlite.WithTx(tx)
	sub, err := ownedSQLiteSubscription(ctx, q, actor, name)
	if err != nil {
		return inbox.Delivery{}, false, err
	}
	now := s.now()
	row, err := q.Claim(ctx, sqlitegen.ClaimParams{
		Subscription: sub.ID, NowSeconds: leaseSeconds(now),
		NowNanos: sql.NullInt64{Int64: int64(now.Nanosecond()), Valid: true},
	})
	if errors.Is(err, sql.ErrNoRows) {
		return inbox.Delivery{}, false, nil
	}
	if err != nil {
		return inbox.Delivery{}, false, fmt.Errorf("find eligible inbox delivery: %w", err)
	}
	delivery := newDelivery(actor.Namespace, name, row.ID, row.MessageID, row.PublisherID, row.PublisherKind, row.Payload, row.Traceparent, now.Add(duration))
	if err := q.WriteLease(ctx, sqlitegen.WriteLeaseParams{
		Token: presentText(delivery.Token), ID: delivery.DeliveryID,
		ExpiresSeconds: leaseSeconds(delivery.ExpiresAt),
		ExpiresNanos:   sql.NullInt64{Int64: int64(delivery.ExpiresAt.Nanosecond()), Valid: true},
	}); err != nil {
		return inbox.Delivery{}, false, fmt.Errorf("write inbox lease: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return inbox.Delivery{}, false, fmt.Errorf("commit inbox claim: %w", err)
	}
	return delivery, true, nil
}

func (s *SQLiteStore) Ack(ctx context.Context, actor identity.Actor, lease inbox.Lease) error {
	return s.settle(ctx, actor, lease, "acked", "")
}

func (s *SQLiteStore) Reject(ctx context.Context, actor identity.Actor, lease inbox.Lease, reason string) error {
	return s.settle(ctx, actor, lease, "rejected", reason)
}

func (s *SQLiteStore) settle(ctx context.Context, actor identity.Actor, lease inbox.Lease, state, reason string) error {
	if lease.Namespace != actor.Namespace {
		return inbox.ErrPermissionDenied
	}
	sub, err := ownedSQLiteSubscription(ctx, s.sqlite, actor, lease.SubscriptionID)
	if err != nil {
		return err
	}
	if lease.DeliveryID == "" || lease.Token == "" {
		return inbox.ErrInvalidArgument
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin inbox settlement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Revoke a matching expired token before reporting it stale: wall time
	// can move backwards before a consumer retries settlement.
	now := s.now()
	result, err := s.sqlite.WithTx(tx).Settle(ctx, sqlitegen.SettleParams{
		NowSeconds: now.Unix(), NowNanos: int64(now.Nanosecond()), SettledState: state,
		SettledReason: reason, Subscription: sub.ID, ID: lease.DeliveryID, Token: presentText(lease.Token),
	})
	if errors.Is(err, sql.ErrNoRows) {
		return inbox.ErrStaleLease
	}
	if err != nil {
		return fmt.Errorf("write inbox settlement: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit inbox settlement: %w", err)
	}
	if result == "pending" {
		return inbox.ErrStaleLease
	}
	return nil
}
