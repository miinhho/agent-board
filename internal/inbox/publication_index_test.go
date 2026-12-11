package inbox

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

func TestInboxPublicationIndexUpgradesExistingSQLite(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "inbox.sqlite")
	legacy, err := schemainit.OpenSQLite(ctx, path, "inbox", schema)
	requireInboxError(t, err, nil)
	_, seedErr := legacy.ExecContext(ctx, `
INSERT INTO inbox_messages VALUES (1, 'ns', 'target', 'jobs', 'publisher', 'user', X'');
INSERT INTO inbox_subscriptions VALUES (1, 'ns', 'first', 'jobs', 'worker'), (2, 'ns', 'second', 'jobs', 'worker'),
 (3, 'ns', 'third', 'jobs', 'worker'), (4, 'ns', 'other', 'other', 'worker');
INSERT INTO inbox_deliveries (id, subscription, message, state) VALUES
 (printf('%032x', 1), 1, 1, 'acked'), (printf('%032x', 300), 2, 1, 'acked'), (printf('%032x', 301), 3, 1, 'rejected');
WITH RECURSIVE seq(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM seq WHERE i < 129)
 INSERT INTO inbox_messages SELECT i, 'ns', printf('other-%d', i), 'other', 'publisher', 'user', X'' FROM seq;
WITH RECURSIVE seq(i) AS (SELECT 2 UNION ALL SELECT i+1 FROM seq WHERE i < 129)
 INSERT INTO inbox_deliveries (id, subscription, message, state) SELECT printf('%032x', i), 4, i, 'acked' FROM seq;`)
	closeErr := legacy.Close()
	requireInboxError(t, seedErr, nil)
	requireInboxError(t, closeErr, nil)

	check := func() {
		t.Helper()
		store, err := OpenSQLite(ctx, path)
		requireInboxError(t, err, nil)
		defer func() { requireInboxError(t, store.Close(), nil) }()
		anchor := fmt.Sprintf("%032x", 1)
		rows, err := store.db.QueryContext(ctx, `EXPLAIN QUERY PLAN `+sqliteInspection.publicationPage, 1, anchor, 2)
		requireInboxError(t, err, nil)
		var plan []string
		for rows.Next() {
			var id, parent, auxiliary int
			var detail string
			requireInboxError(t, rows.Scan(&id, &parent, &auxiliary, &detail), nil)
			plan = append(plan, detail)
		}
		requireInboxError(t, rows.Err(), nil)
		requireInboxError(t, rows.Close(), nil)
		if !slices.ContainsFunc(plan, func(detail string) bool {
			return strings.Contains(detail, "inbox_publication_deliveries") &&
				strings.Contains(detail, "message=?") && strings.Contains(detail, "id>?")
		}) {
			t.Fatalf("page does not seek within the exact publication: %v", plan)
		}

		page, next, err := store.ListPublicationDeliveries(ctx, "ns", "target", anchor, 1)
		requireInboxError(t, err, nil)
		want := PublicationDeliverySummary{ID: fmt.Sprintf("%032x", 300), SubscriptionID: "second", State: "acked"}
		if !slices.Equal(page, []PublicationDeliverySummary{want}) || next != want.ID {
			t.Fatalf("page = %v, cursor %q; want %v and its exact delivery ID", page, next, want)
		}
		last, next, err := store.ListPublicationDeliveries(ctx, "ns", "target", next, 1)
		requireInboxError(t, err, nil)
		want = PublicationDeliverySummary{ID: fmt.Sprintf("%032x", 301), SubscriptionID: "third", State: "rejected"}
		if !slices.Equal(last, []PublicationDeliverySummary{want}) || next != "" {
			t.Fatalf("last page = %v, cursor %q; want %v and no cursor", last, next, want)
		}
	}
	check()
	check()
}

func TestInboxPublicationIndexFailurePreservesExistingSQLite(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "inbox.sqlite")
	legacy, err := schemainit.OpenSQLite(ctx, path, "inbox", schema)
	requireInboxError(t, err, nil)
	_, seedErr := legacy.ExecContext(ctx, `CREATE INDEX inbox_publication_deliveries ON inbox_messages (topic);
	INSERT INTO inbox_messages VALUES (1, 'ns', 'target', 'jobs', 'publisher', 'user', X'');`)
	closeErr := legacy.Close()
	requireInboxError(t, seedErr, nil)
	requireInboxError(t, closeErr, nil)
	if s, err := OpenSQLite(ctx, path); err == nil || s != nil {
		if s != nil {
			_ = s.Close()
		}
		t.Fatalf("opened despite the index name conflict: %v", err)
	}
	legacy, err = schemainit.OpenSQLite(ctx, path, "inbox", schema)
	requireInboxError(t, err, nil)
	t.Cleanup(func() { requireInboxError(t, legacy.Close(), nil) })
	var id, indexTable string
	requireInboxError(t, legacy.QueryRowContext(ctx, `SELECT message_id FROM inbox_messages`).Scan(&id), nil)
	requireInboxError(t, legacy.QueryRowContext(ctx, `SELECT tbl_name FROM main.sqlite_schema WHERE name = 'inbox_publication_deliveries'`).Scan(&indexTable), nil)
	if id != "target" || indexTable != "inbox_messages" {
		t.Fatalf("failed upgrade changed the database: message %q, index table %q", id, indexTable)
	}
}

func TestInboxPublicationIndexUpgradesExistingPostgres(t *testing.T) {
	ctx := t.Context()
	dsn := dbtest.DSN(t, "postgres")
	var id string
	t.Run("persist-without-index", func(t *testing.T) {
		store, err := OpenServerStore(t.Context(), "postgres", dsn)
		requireInboxError(t, err, nil)
		t.Cleanup(func() { requireInboxError(t, store.Close(), nil) })
		_, err = store.db.ExecContext(t.Context(), `DROP INDEX inbox_publication_deliveries`)
		requireInboxError(t, err, nil)
		actor := identity.Actor{Namespace: "ns", Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
		requireInboxError(t, store.Subscribe(t.Context(), actor, SubscribeRequest{Topic: "jobs", SubscriptionID: "recipient"}), nil)
		requireInboxError(t, store.Publish(t.Context(), actor, PublishRequest{Topic: "jobs", MessageID: "target"}), nil)
		requireInboxError(t, store.db.QueryRowContext(t.Context(), `SELECT id FROM inbox_deliveries`).Scan(&id), nil)
	})
	if t.Failed() {
		return
	}
	store, err := OpenServerStore(ctx, "postgres", dsn)
	requireInboxError(t, err, nil)
	t.Cleanup(func() { requireInboxError(t, store.Close(), nil) })
	var index sql.NullString
	requireInboxError(t, store.db.QueryRowContext(ctx, `SELECT pg_get_indexdef(to_regclass('inbox_publication_deliveries'))`).Scan(&index), nil)
	if !index.Valid || !strings.HasSuffix(index.String, "USING btree (message_seq, id)") {
		t.Fatalf("publication index after reopen: %v", index)
	}
	rows, next, err := store.ListPublicationDeliveries(ctx, "ns", "target", "", 1)
	requireInboxError(t, err, nil)
	if !slices.Equal(rows, []PublicationDeliverySummary{{ID: id, SubscriptionID: "recipient", State: "pending"}}) || next != "" {
		t.Fatalf("persisted publication page = %v, cursor %q", rows, next)
	}
}
