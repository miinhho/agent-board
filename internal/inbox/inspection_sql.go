package inbox

import (
	"context"
	"database/sql"
	"errors"
)

type inspectionQueries struct {
	subscription, subscriptions  string
	deliveryPosition, deliveries string
	detail                       string
}

func makeInspectionQueries(prepare func(string) string, subScope, deliveries, deliveryFilter, sequence string) inspectionQueries {
	const subColumns = `s.name, CASE WHEN octet_length(s.topic) <= 1024 THEN s.topic END,
		CASE WHEN octet_length(s.workload_id) <= 1024 THEN s.workload_id END`
	const deliveryColumns = `d.id, CASE WHEN octet_length(m.message_id) <= 1024 THEN m.message_id END,
		CASE WHEN octet_length(m.publisher_id) <= 1024 THEN m.publisher_id END, m.publisher_kind, d.state`
	return inspectionQueries{
		subscription:     prepare(`SELECT s.id` + subScope + ` AND s.name = ?`),
		subscriptions:    prepare(`SELECT ` + subColumns + subScope + ` AND s.id > ? ORDER BY s.id LIMIT ?`),
		deliveryPosition: prepare(`SELECT ` + sequence + ` FROM inbox_deliveries d` + deliveryFilter + ` AND d.id = ?`),
		deliveries:       prepare(`SELECT ` + deliveryColumns + deliveries + deliveryFilter + ` AND ` + sequence + ` > ? ORDER BY ` + sequence + ` LIMIT ?`),
		detail: prepare(`SELECT ` + deliveryColumns + `, substr(m.payload, 1, 16384), octet_length(m.payload) > 16384,
			CASE WHEN octet_length(d.reason) <= 1024 THEN d.reason END, COALESCE(octet_length(d.reason), 0) > 1024` + deliveries + deliveryFilter + ` AND d.id = ?`),
	}
}

var sqliteInspection = makeInspectionQueries(func(q string) string { return q },
	` FROM inbox_subscriptions s WHERE s.namespace = ?`,
	` FROM inbox_deliveries d JOIN inbox_messages m ON m.sequence = d.message`, ` WHERE d.subscription = ?`, `d.message`)

var serverInspection = func() (out [2]inspectionQueries) {
	for _, d := range []dialect{mysql, postgres} {
		out[d] = makeInspectionQueries(func(q string) string { return statement(q)[d] },
			` FROM inbox_subscriptions s JOIN inbox_namespaces n ON n.id = s.namespace WHERE n.namespace_key = ? AND n.namespace_id = ?`,
			` FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq`, ` WHERE d.subscription_id = ?`, `d.message_seq`)
	}
	return out
}()

type inspectionReader struct {
	db        *sql.DB
	queries   *inspectionQueries
	scope     []any
	binaryIDs bool
}

func (s *SQLiteStore) inspection(namespace string) inspectionReader {
	return inspectionReader{s.db, &sqliteInspection, []any{namespace}, false}
}

func (s *ServerStore) inspection(namespace string) inspectionReader {
	return inspectionReader{s.db, &serverInspection[s.dialect], []any{lookupKey(namespace), []byte(namespace)}, true}
}

func (r inspectionReader) id(value string) any {
	if r.binaryIDs {
		return []byte(value)
	}
	return value
}

func (r inspectionReader) subscription(ctx context.Context, id string) (int64, error) {
	var number int64
	err := r.db.QueryRowContext(ctx, r.queries.subscription, append(r.scope, r.id(id))...).Scan(&number)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrNotFound
	}
	return number, err
}

func (r inspectionReader) listSubscriptions(ctx context.Context, after string, size int) ([]SubscriptionSummary, string, error) {
	var position int64
	if after != "" {
		var err error
		position, err = r.subscription(ctx, after)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				err = ErrInvalidArgument
			}
			return nil, "", err
		}
	}
	rows, err := r.db.QueryContext(ctx, r.queries.subscriptions, append(r.scope, position, size+1)...)
	if err != nil {
		return nil, "", err
	}
	return readInspectionPage(rows, size, func(rows *sql.Rows) (SubscriptionSummary, string, error) {
		var item SubscriptionSummary
		var topic, owner sql.NullString
		err := rows.Scan(&item.ID, &topic, &owner)
		item.Topic, item.TopicOmitted = topic.String, !topic.Valid
		item.WorkloadID, item.WorkloadIDOmitted = owner.String, !owner.Valid
		return item, item.ID, err
	})
}

func (r inspectionReader) listDeliveries(ctx context.Context, subscriptionID, after string, size int) ([]DeliverySummary, string, error) {
	sub, err := r.subscription(ctx, subscriptionID)
	if err != nil {
		return nil, "", err
	}
	var position int64
	if after != "" {
		err := r.db.QueryRowContext(ctx, r.queries.deliveryPosition, sub, r.id(after)).Scan(&position)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				err = ErrInvalidArgument
			}
			return nil, "", err
		}
	}
	rows, err := r.db.QueryContext(ctx, r.queries.deliveries, sub, position, size+1)
	if err != nil {
		return nil, "", err
	}
	return readInspectionPage(rows, size, func(rows *sql.Rows) (DeliverySummary, string, error) {
		item, err := scanDeliveryView(rows, false)
		return item.DeliverySummary, item.ID, err
	})
}

func (r inspectionReader) getDelivery(ctx context.Context, subscriptionID, deliveryID string) (DeliveryView, error) {
	sub, err := r.subscription(ctx, subscriptionID)
	if err != nil {
		return DeliveryView{}, err
	}
	row := r.db.QueryRowContext(ctx, r.queries.detail, sub, r.id(deliveryID))
	view, err := scanDeliveryView(row, true)
	if errors.Is(err, sql.ErrNoRows) {
		return DeliveryView{}, ErrNotFound
	}
	return view, err
}

func scanDeliveryView(row interface{ Scan(...any) error }, detail bool) (DeliveryView, error) {
	var item DeliveryView
	var message, publisher, reason sql.NullString
	args := []any{&item.ID, &message, &publisher, &item.Publisher.Kind, &item.State}
	if detail {
		args = append(args, &item.PayloadPreview, &item.PayloadTruncated, &reason, &item.RejectionReasonOmitted)
	}
	err := row.Scan(args...)
	item.MessageID, item.MessageIDOmitted = message.String, !message.Valid
	item.Publisher.SubjectID, item.PublisherIDOmitted = publisher.String, !publisher.Valid
	item.RejectionReason = reason.String
	return item, err
}

func readInspectionPage[T any](rows *sql.Rows, size int, scan func(*sql.Rows) (T, string, error)) ([]T, string, error) {
	defer func() { _ = rows.Close() }()
	var items []T
	var last string
	for rows.Next() {
		if len(items) == size {
			return items, last, nil
		}
		item, id, err := scan(rows)
		if err != nil {
			return nil, "", err
		}
		items = append(items, item)
		last = id
	}
	return items, "", rows.Err()
}

func (s *SQLiteStore) ListSubscriptions(ctx context.Context, namespace, after string, size int) ([]SubscriptionSummary, string, error) {
	return s.inspection(namespace).listSubscriptions(ctx, after, size)
}

func (s *ServerStore) ListSubscriptions(ctx context.Context, namespace, after string, size int) ([]SubscriptionSummary, string, error) {
	return s.inspection(namespace).listSubscriptions(ctx, after, size)
}

func (s *SQLiteStore) ListDeliveries(ctx context.Context, namespace, subscriptionID, after string, size int) ([]DeliverySummary, string, error) {
	return s.inspection(namespace).listDeliveries(ctx, subscriptionID, after, size)
}

func (s *ServerStore) ListDeliveries(ctx context.Context, namespace, subscriptionID, after string, size int) ([]DeliverySummary, string, error) {
	return s.inspection(namespace).listDeliveries(ctx, subscriptionID, after, size)
}

func (s *SQLiteStore) GetDelivery(ctx context.Context, namespace, subscriptionID, deliveryID string) (DeliveryView, error) {
	return s.inspection(namespace).getDelivery(ctx, subscriptionID, deliveryID)
}

func (s *ServerStore) GetDelivery(ctx context.Context, namespace, subscriptionID, deliveryID string) (DeliveryView, error) {
	return s.inspection(namespace).getDelivery(ctx, subscriptionID, deliveryID)
}
