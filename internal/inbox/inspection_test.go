package inbox

import (
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type inspectionTestStore interface {
	Store
	Close() error
	inspection(string) inspectionReader
}

func openInspectionTestStore(t *testing.T, backend string) inspectionTestStore {
	t.Helper()
	var store inspectionTestStore
	var err error
	if backend == "sqlite" {
		store, err = OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "inspection.sqlite"))
	} else {
		store, err = OpenServerStore(t.Context(), backend, dbtest.DSN(t, backend))
	}
	requireInboxError(t, err, nil)
	t.Cleanup(func() { requireInboxError(t, store.Close(), nil) })
	return store
}

func TestInboxInspectionPreservesLeases(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			store := openInspectionTestStore(t, backend)
			op := identity.Actor{Namespace: "ns", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}
			worker := identity.Actor{Namespace: op.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: "worker"}}
			policy, err := identity.NewNamespaces(map[string]identity.Membership{
				op.Namespace: {Members: []identity.Principal{op.Principal, worker.Principal}, Operators: []identity.Principal{op.Principal}},
			})
			requireInboxError(t, err, nil)
			svc, err := NewService(store, time.Minute, policy)
			requireInboxError(t, err, nil)
			const sub = "subscription"
			topic := strings.Repeat("é", 600)
			requireInboxError(t, svc.RegisterSubscription(ctx, op, SubscribeRequest{Topic: topic, SubscriptionID: sub}, worker.SubjectID), nil)
			requireInboxError(t, svc.RegisterSubscription(ctx, op, SubscribeRequest{Topic: "other", SubscriptionID: "second"}, worker.SubjectID), nil)
			first, next, err := svc.ListSubscriptions(ctx, op, "", 1)
			requireInboxError(t, err, nil)
			if len(first) != 1 || next != sub || first[0].ID != sub || first[0].WorkloadID != worker.SubjectID || !first[0].TopicOmitted || first[0].Topic != "" {
				t.Fatalf("first subscription page: %+v, %q", first, next)
			}
			last, next, err := svc.ListSubscriptions(ctx, op, next, 1)
			requireInboxError(t, err, nil)
			if len(last) != 1 || next != "" || last[0].ID != "second" || last[0].Topic != "other" {
				t.Fatalf("last subscription page: %+v, %q", last, next)
			}
			payload := bytes.Repeat([]byte{0x00, 0xff, 0x61}, 6500)
			oversizedID := strings.Repeat("x", 1500)
			for _, id := range []string{"acked", "rejected", "leased", oversizedID, "untouched"} {
				requireInboxError(t, svc.Publish(ctx, op, PublishRequest{Topic: topic, MessageID: id, Payload: payload}), nil)
			}
			claim := func(want string) Delivery {
				t.Helper()
				d, found, err := svc.Claim(ctx, worker, sub)
				requireInboxError(t, err, nil)
				if !found || d.MessageID != want {
					t.Fatalf("claimed message %q, want %q", d.MessageID, want)
				}
				return d
			}
			acked := claim("acked")
			requireInboxError(t, svc.Ack(ctx, worker, acked.Lease), nil)
			rejected := claim("rejected")
			requireInboxError(t, svc.Reject(ctx, worker, rejected.Lease, "operator fixture reason"), nil)
			leased, expired := claim("leased"), claim(oversizedID)
			reader := store.inspection(op.Namespace)
			bind := func(query string) string {
				if backend == "postgres" {
					return statement(query)[postgres]
				}
				return query
			}
			_, err = reader.db.ExecContext(ctx, bind(`UPDATE inbox_deliveries SET expires_seconds=1, expires_nanos=0 WHERE id=?`), reader.id(expired.DeliveryID))
			requireInboxError(t, err, nil)
			type deliveryRow struct {
				state, token, reason sql.NullString
				seconds, nanos       sql.NullInt64
			}
			observe := func(ctx context.Context, id string) deliveryRow {
				t.Helper()
				var got deliveryRow
				err := reader.db.QueryRowContext(ctx, bind(`SELECT state,token,reason,expires_seconds,expires_nanos FROM inbox_deliveries WHERE id=?`), reader.id(id)).
					Scan(&got.state, &got.token, &got.reason, &got.seconds, &got.nanos)
				requireInboxError(t, err, nil)
				return got
			}
			before := make(map[string]deliveryRow, 4)
			for _, entry := range []Delivery{acked, rejected, leased, expired} {
				before[entry.DeliveryID] = observe(ctx, entry.DeliveryID)
			}
			p1, cursor, err := svc.ListDeliveries(ctx, op, sub, "", 4)
			requireInboxError(t, err, nil)
			if len(p1) != 4 || cursor != expired.DeliveryID || p1[0].State != "acked" || p1[1].State != "rejected" || p1[2].State != "pending" || p1[3].State != "pending" {
				t.Fatalf("delivery outcome page: %+v; %q", p1, cursor)
			}
			p2, next, err := svc.ListDeliveries(ctx, op, sub, cursor, 4)
			requireInboxError(t, err, nil)
			if len(p2) != 1 || next != "" || p2[0].MessageID != "untouched" || p2[0].State != "pending" {
				t.Fatalf("delivery continuation: %+v; %q", p2, next)
			}
			_, _, err = svc.ListDeliveries(ctx, op, "second", cursor, 4)
			requireInboxError(t, err, ErrInvalidArgument)
			for _, entry := range append(p1, p2...) {
				view, err := svc.GetDelivery(ctx, op, sub, entry.ID)
				requireInboxError(t, err, nil)
				if view.Publisher != op.Principal || view.State != entry.State || !view.PayloadTruncated || !bytes.Equal(view.PayloadPreview, payload[:16384]) {
					t.Fatalf("incorrect delivery detail for %q", entry.ID)
				}
				if entry.ID == rejected.DeliveryID && view.RejectionReason != "operator fixture reason" {
					t.Fatalf("lost rejection reason: %q", view.RejectionReason)
				}
				if entry.ID == expired.DeliveryID && (!view.MessageIDOmitted || view.MessageID != "") {
					t.Fatalf("oversized message ID was not marked omitted")
				}
			}
			_, _, err = svc.ListDeliveries(ctx, op, sub, "", 0)
			requireInboxError(t, err, nil)
			pending, _, err := svc.SearchDeliveries(ctx, op, sub, "", 0, DeliveryFilter{State: "pending"})
			requireInboxError(t, err, nil)
			if len(pending) != 3 || pending[0].ID != leased.DeliveryID || pending[1].ID != expired.DeliveryID || pending[2].MessageID != "untouched" {
				t.Fatalf("search did not return stored pending deliveries independently of leases: %+v", pending)
			}
			oversized, _, err := svc.SearchDeliveries(ctx, op, sub, "", 1, DeliveryFilter{MessageID: oversizedID, State: "pending"})
			requireInboxError(t, err, nil)
			if len(oversized) != 1 || oversized[0].ID != expired.DeliveryID || !oversized[0].MessageIDOmitted {
				t.Fatalf("search failed to match the stored message ID behind an omitted field: %+v", oversized)
			}
			for id, original := range before {
				if got := observe(ctx, id); got != original {
					t.Fatalf("inspection changed delivery %q: %+v → %+v", id, original, got)
				}
			}
			requireInboxError(t, svc.Ack(ctx, worker, leased.Lease), nil)
			requireInboxError(t, svc.Ack(ctx, worker, expired.Lease), ErrStaleLease)
			if again := claim(oversizedID); again.DeliveryID != expired.DeliveryID || again.Token == expired.Token {
				t.Fatal("expired lease was not redelivered under a fresh token")
			}
			claim("untouched")
		})
	}
}
