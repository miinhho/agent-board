package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
)

func TestInboxServerClaimPlans(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			dsn := dbtest.DSN(t, driver)
			if driver == "mysql" {
				cfg, err := mysql.ParseDSN(dsn)
				requireInboxError(t, err, nil)
				if cfg.Params == nil {
					cfg.Params = make(map[string]string, 1)
				}
				cfg.Params["group_concat_max_len"] = "4"
				dsn = cfg.FormatDSN()
			}
			store, err := OpenServerStore(ctx, driver, dsn)
			requireInboxError(t, err, nil)
			defer func() { _ = store.Close() }()
			if driver == "mysql" {
				_, err := store.db.ExecContext(ctx, `ALTER TABLE inbox_deliveries ALTER INDEX inbox_claim_unleased INVISIBLE`)
				requireInboxError(t, err, nil)
				if other, err := OpenServerStore(ctx, driver, dsn); other != nil {
					_ = other.Close()
					t.Fatal("open accepted an invisible claim index")
				} else {
					requireInboxError(t, err, schemainit.ErrIncompatible)
				}
			}

			// Dropping the indexes after installation recreates the prior layout.
			for _, name := range []string{"inbox_claim_unleased", "inbox_claim_expired"} {
				stmt := "DROP INDEX " + name
				if driver == "mysql" {
					stmt += " ON inbox_deliveries"
				}
				_, err := store.db.ExecContext(ctx, stmt)
				requireInboxError(t, err, nil)
			}
			actor := identity.Actor{Namespace: "plan", Principal: identity.Principal{SubjectID: "worker", Kind: identity.Workload}}
			const subscription = "sub"
			requireInboxError(t, store.Subscribe(ctx, actor, inbox.SubscribeRequest{Topic: "events", SubscriptionID: subscription}), nil)
			sub := seedServerClaimPrefix(t, store.db)

			// Reopen populated state twice: the first open backfills the indexes;
			// the second must recognize them without attempting duplicate DDL.
			upgraded, err := OpenServerStore(ctx, driver, dsn)
			requireInboxError(t, err, nil)
			requireInboxError(t, upgraded.Close(), nil)
			reopened, err := OpenServerStore(ctx, driver, dsn)
			requireInboxError(t, err, nil)
			defer func() { _ = reopened.Close() }()

			analyze, explain := "ANALYZE inbox_deliveries, inbox_messages", "EXPLAIN (FORMAT JSON) "
			if driver == "mysql" {
				analyze, explain = "ANALYZE TABLE inbox_deliveries, inbox_messages", "EXPLAIN FORMAT=JSON "
			}
			_, err = reopened.db.ExecContext(ctx, analyze)
			requireInboxError(t, err, nil)
			capture := &claimPlanQuery{DB: reopened.db}
			q := serverQueries{}
			if driver == "mysql" {
				q.mysql = mysqlgen.New(capture)
			} else {
				q.postgres = postgresgen.New(capture)
			}
			key := subscriptionLookup(actor.Namespace, subscription)
			probeParams := postgresgen.ProbeClaimParams{
				WorkloadID: []byte(actor.SubjectID), NamespaceKey: key.NamespaceKey, NamespaceID: key.NamespaceID,
				NameKey: key.NameKey, Name: key.Name,
			}
			probe, err := q.probeClaim(ctx, probeParams)
			requireInboxError(t, err, nil)
			if !probe.Eligible {
				t.Fatal("probe missed the eligible tail")
			}
			checkServerClaimPlan(t, driver, "probe", capture.explain(t, explain))

			row, err := q.claim(ctx, sub, time.Unix(100, 24))
			requireInboxError(t, err, nil)
			if string(row.MessageID) != "earlier-expiry" {
				t.Fatalf("claim selected %q one nanosecond before it was eligible", row.MessageID)
			}

			row, err = q.claim(ctx, sub, time.Unix(100, 25))
			requireInboxError(t, err, nil)
			if string(row.MessageID) != "expired" || string(row.Payload) != "expired-payload" || row.Traceparent != "expired-trace" {
				t.Fatalf("claim did not select the expired delivery at its exact boundary: %+v", row)
			}
			checkServerClaimPlan(t, driver, "claim", capture.explain(t, explain))
			if driver == "postgres" {
				checkServerClaimPlan(t, driver, "generic claim", capture.explainGenericPostgres(t))
			}

			_, err = reopened.db.ExecContext(ctx, `UPDATE inbox_deliveries SET state = 'acked' WHERE expires_seconds IS NULL`)
			requireInboxError(t, err, nil)
			probe, err = q.probeClaim(ctx, probeParams)
			requireInboxError(t, err, nil)
			if !probe.Eligible {
				t.Fatal("probe missed expired leases when no unleased delivery remained")
			}
		})
	}
}

func seedServerClaimPrefix(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	ctx := t.Context()
	var ns, sub int64
	err := db.QueryRowContext(ctx, `SELECT namespace, id FROM inbox_subscriptions`).Scan(&ns, &sub)
	requireInboxError(t, err, nil)

	var insert strings.Builder
	insert.WriteString(`INSERT INTO inbox_messages (namespace, message_key, message_id, topic, publisher_id, publisher_kind, payload, traceparent) VALUES `)
	for i := range 8192 {
		fmt.Fprintf(&insert, `(%d,'%d','%d','events','publisher','workload','live-payload','live-trace'),`, ns, i, i)
	}
	fmt.Fprintf(&insert, `(%d,'expired','expired','events','publisher','workload','expired-payload','expired-trace'),
		(%d,'earlier-expiry','earlier-expiry','events','publisher','workload','other-payload','other-trace'),
		(%d,'unleased','unleased','events','publisher','workload','unleased-payload','unleased-trace')`, ns, ns, ns)
	_, err = db.ExecContext(ctx, insert.String())
	requireInboxError(t, err, nil)

	_, err = db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO inbox_deliveries
		(subscription_id, message_seq, token, expires_seconds, expires_nanos)
		SELECT %d, seq, CASE WHEN message_id <> 'unleased' THEN message_id END,
			CASE message_id WHEN 'unleased' THEN NULL WHEN 'expired' THEN 100 WHEN 'earlier-expiry' THEN 99 ELSE 4102444800 END,
			CASE message_id WHEN 'unleased' THEN NULL WHEN 'expired' THEN 25 ELSE 0 END
		FROM inbox_messages`, sub))
	requireInboxError(t, err, nil)
	return sub
}

type claimPlanQuery struct {
	*sql.DB
	query string
	args  []any
}

func (q *claimPlanQuery) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	q.query, q.args = query, args
	return q.DB.QueryRowContext(ctx, query, args...)
}

func (q *claimPlanQuery) explain(t *testing.T, prefix string) string {
	t.Helper()
	var plan string
	err := q.DB.QueryRowContext(t.Context(), prefix+q.query, q.args...).Scan(&plan)
	requireInboxError(t, err, nil)
	return plan
}

func (q *claimPlanQuery) explainGenericPostgres(t *testing.T) string {
	t.Helper()
	conn, err := q.Conn(t.Context())
	requireInboxError(t, err, nil)
	defer func() { _ = conn.Close() }()
	var plan string
	// EXPLAIN GENERIC_PLAN needs the placeholders sent literally without bind parameters.
	err = conn.Raw(func(driverConn any) error {
		pg := driverConn.(*stdlib.Conn).Conn().PgConn()
		result, err := pg.Exec(t.Context(), "EXPLAIN (GENERIC_PLAN, FORMAT JSON) "+q.query).ReadAll()
		if err == nil {
			plan = string(result[0].Rows[0][0])
		}
		return err
	})
	requireInboxError(t, err, nil)
	return plan
}

func checkServerClaimPlan(t *testing.T, driver, operation, plan string) {
	t.Helper()
	var tree any
	requireInboxError(t, json.Unmarshal([]byte(plan), &tree), nil)

	var unleased, expired, messageLookup bool
	var visit func(any)
	visit = func(node any) {
		switch node := node.(type) {
		case map[string]any:
			if driver == "mysql" {
				parts, _ := node["used_key_parts"].([]any)
				expiryKey := len(parts) >= 3 && parts[0] == "subscription_id" && parts[1] == "state" && parts[2] == "expires_seconds"
				switch node["key"] {
				case "inbox_claim_unleased":
					unleased = expiryKey
				case "inbox_claim_expired":
					expired = expiryKey && len(parts) >= 4 && parts[3] == "expires_nanos" && node["access_type"] == "range"
				case "PRIMARY":
					access := node["access_type"]
					messageLookup = messageLookup || (node["table_name"] == "m" && (access == "const" || access == "eq_ref"))
				}
			} else {
				cond, _ := node["Index Cond"].(string)
				switch node["Index Name"] {
				case "inbox_claim_unleased":
					unleased = strings.Contains(cond, "subscription_id")
				case "inbox_claim_expired":
					expired = strings.Contains(cond, "subscription_id") && strings.Contains(cond, "expires_seconds") &&
						strings.Contains(cond, "expires_nanos") && strings.Contains(cond, "<=")
				case "inbox_messages_pkey":
					messageLookup = strings.Contains(cond, "seq =")
				}
			}
			for _, child := range node {
				visit(child)
			}
		case []any:
			for _, child := range node {
				visit(child)
			}
		}
	}
	visit(tree)
	if !unleased || !expired || messageLookup != (operation != "probe") {
		t.Fatalf("%s plan lacks independent unleased/expiry seeks or the expected message lookup (unleased=%t expired=%t message=%t):\n%s",
			operation, unleased, expired, messageLookup, plan)
	}
}
