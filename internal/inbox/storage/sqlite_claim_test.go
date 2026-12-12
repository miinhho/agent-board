package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/inbox/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

func TestInboxSQLiteClaimUsesSeparateIndexSeeks(t *testing.T) {
	_, store := openTestInbox(t, filepath.Join(t.TempDir(), "inbox.sqlite"), time.Second, time.Now)
	plan := &sqliteClaimPlan{DB: store.db, t: t}
	queries := sqlitegen.New(plan)
	ctx := t.Context()
	seconds := sql.NullInt64{Int64: 100, Valid: true}
	nanos := sql.NullInt64{Int64: 50, Valid: true}
	const unleased = "SEARCH d USING INDEX inbox_claim_unleased (subscription=?)"
	const expired = "SEARCH d USING COVERING INDEX inbox_claim_expired (subscription=? AND expires_seconds>? AND (expires_seconds,expires_nanos)<(?,?))"
	_, err := queries.ProbeClaim(ctx, sqlitegen.ProbeClaimParams{
		Namespace: "scope", Name: "subscription", WorkloadID: "worker", NowSeconds: seconds, NowNanos: nanos,
	})
	requireInboxError(t, err, sql.ErrNoRows)
	plan.require(unleased, expired)

	_, err = queries.Claim(ctx, sqlitegen.ClaimParams{Subscription: 1, NowSeconds: seconds, NowNanos: nanos})
	requireInboxError(t, err, sql.ErrNoRows)
	plan.require(unleased, expired, "SEARCH m USING INTEGER PRIMARY KEY", "SEARCH p USING INTEGER PRIMARY KEY")
}

type sqliteClaimPlan struct {
	*sql.DB
	t       *testing.T
	details string
}

func (p *sqliteClaimPlan) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	rows, err := p.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		p.t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var plan strings.Builder
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
			p.t.Fatal(err)
		}
		plan.WriteString(detail)
		plan.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		p.t.Fatal(err)
	}
	p.details = plan.String()
	return p.DB.QueryRowContext(ctx, query, args...)
}

func (p *sqliteClaimPlan) require(want ...string) {
	p.t.Helper()
	for _, part := range want {
		if !strings.Contains(p.details, part) {
			p.t.Errorf("plan lacks %q:\n%s", part, p.details)
		}
	}
}

func TestInboxSQLiteClaimIndexesUpgradeAndPreserveOrder(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "legacy.sqlite")
	legacy, err := schemainit.OpenValidatedSQLite(ctx, path, "inbox", sqliteSchema, validateSQLite)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = legacy.Close() }()
	const trace = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
	_, err = legacy.ExecContext(ctx, `INSERT INTO inbox_subscriptions VALUES (1, 'scope', 'subscription', 'topic', 'worker');
		INSERT INTO inbox_messages VALUES
			(1, 'scope', 'same-second-live', 'topic', 'worker', 'workload', x'01'),
			(2, 'scope', 'at-expiry', 'topic', 'worker', 'workload', x'0203'),
			(3, 'scope', 'ready', 'topic', 'worker', 'workload', x'04'),
			(4, 'scope', 'already-expired', 'topic', 'worker', 'workload', x'05');
		INSERT INTO inbox_deliveries (id, subscription, message, token, expires_seconds, expires_nanos) VALUES
			('live', 1, 1, 'old1', 100, 51), ('equal', 1, 2, 'old2', 100, 50),
			('ready', 1, 3, NULL, NULL, NULL), ('expired', 1, 4, 'old4', 99, 900);
		INSERT INTO inbox_publisher_traces VALUES (2, '`+trace+`');`)
	requireInboxError(t, err, nil)
	legacyVersion := sqliteClaimSchemaVersion(t, legacy)
	requireInboxError(t, legacy.Close(), nil)

	now := time.Unix(100, 50)
	service, store := openTestInbox(t, path, time.Second, func() time.Time { return now })
	version := sqliteClaimSchemaVersion(t, store.db)
	if version != legacyVersion+2 {
		t.Fatalf("upgrade schema version = %d, want %d after two additive indexes", version, legacyVersion+2)
	}
	actor := identity.Actor{Namespace: "scope", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
	first := claimTestDelivery(t, service, actor, "subscription")
	if first.MessageID != "at-expiry" || first.DeliveryID != "equal" || first.Token == "old2" || first.PublisherTraceparent != trace || string(first.Payload) != "\x02\x03" {
		t.Fatalf("exact-expiry claim lost order or delivery data: %+v", first)
	}
	for _, want := range []string{"ready", "already-expired"} {
		if got := claimTestDelivery(t, service, actor, "subscription"); got.MessageID != want {
			t.Fatalf("claimed %q, want %q", got.MessageID, want)
		}
	}
	assertNoInboxDelivery(t, service, actor, "subscription")
	requireInboxError(t, store.Close(), nil)

	service, store = openTestInbox(t, path, time.Second, func() time.Time { return now })
	if got := sqliteClaimSchemaVersion(t, store.db); got != version {
		t.Fatalf("second open changed schema version from %d to %d", version, got)
	}
	assertNoInboxDelivery(t, service, actor, "subscription")
	now = now.Add(time.Nanosecond)
	if got := claimTestDelivery(t, service, actor, "subscription"); got.MessageID != "same-second-live" {
		t.Fatalf("next nanosecond claim = %q, want previously live message", got.MessageID)
	}
}

func TestInboxSQLiteClaimRejectsConflictingIndex(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "legacy.sqlite")
	legacy, err := schemainit.OpenValidatedSQLite(ctx, path, "inbox", sqliteSchema, validateSQLite)
	requireInboxError(t, err, nil)
	_, err = legacy.ExecContext(ctx, `CREATE INDEX inbox_claim_unleased ON inbox_deliveries (subscription, message)
		WHERE state = 'acked' AND expires_seconds IS NULL`)
	requireInboxError(t, err, nil)
	version := sqliteClaimSchemaVersion(t, legacy)

	if store, err := OpenSQLite(ctx, path); store != nil {
		_ = store.Close()
		t.Fatal("open accepted a claim index for settled deliveries")
	} else {
		requireInboxError(t, err, schemainit.ErrIncompatible)
	}
	if got := sqliteClaimSchemaVersion(t, legacy); got != version {
		t.Fatalf("rejected open changed schema version from %d to %d", version, got)
	}
	requireInboxError(t, legacy.Close(), nil)
}

func sqliteClaimSchemaVersion(t *testing.T, db *sql.DB) int {
	t.Helper()
	var version int
	requireInboxError(t, db.QueryRowContext(t.Context(), "PRAGMA schema_version").Scan(&version), nil)
	return version
}
