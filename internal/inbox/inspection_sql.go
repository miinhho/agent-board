package inbox

import (
	"context"
	"database/sql"
	"errors"
	"unicode/utf8"
)

type inspectionQueries struct {
	subscription, deliveryPosition, detail          string
	subscriptions, deliveries                       inspectionPageQueries
	publication, publicationAnchor, publicationPage string
}

const (
	firstInspectionFilter = 1 << iota
	secondInspectionFilter
)

type inspectionPageQueries [4]string

func makeInspectionPageQueries(prepare func(string) string, base, order, first, second string) (out inspectionPageQueries) {
	for i := range out {
		query := base
		if i&firstInspectionFilter != 0 {
			query += ` AND ` + first + ` = ?`
		}
		if i&secondInspectionFilter != 0 {
			query += ` AND ` + second + ` = ?`
		}
		out[i] = prepare(query + ` ORDER BY ` + order + ` LIMIT ?`)
	}
	return out
}

func makeInspectionQueries(prepare func(string) string, subScope, deliveries, deliveryScope, sequence, stateColumn, publication, recipients string) inspectionQueries {
	const subColumns = `s.name, CASE WHEN octet_length(s.topic) <= 1024 THEN s.topic END,
		CASE WHEN octet_length(s.workload_id) <= 1024 THEN s.workload_id END`
	const deliveryColumns = `d.id, CASE WHEN octet_length(m.message_id) <= 1024 THEN m.message_id END,
		CASE WHEN octet_length(m.publisher_id) <= 1024 THEN m.publisher_id END, m.publisher_kind, d.state`
	// Message sequence identifies the publication, not the delivery. Use the
	// delivery ID to break ties even on stores without a uniqueness constraint
	// on the subscription and message pair.
	deliveryOrder := sequence + `, d.id`
	return inspectionQueries{
		subscription:     prepare(`SELECT s.id` + subScope + ` AND s.name = ?`),
		subscriptions:    makeInspectionPageQueries(prepare, `SELECT `+subColumns+subScope+` AND s.id > ?`, `s.id`, `s.name`, `s.topic`),
		deliveryPosition: prepare(`SELECT ` + sequence + ` FROM inbox_deliveries d` + deliveryScope + ` AND d.id = ?`),
		deliveries: makeInspectionPageQueries(prepare, `SELECT `+deliveryColumns+deliveries+deliveryScope+
			` AND (`+deliveryOrder+`) > (?, ?)`, deliveryOrder, `m.message_id`, stateColumn),
		detail: prepare(`SELECT ` + deliveryColumns + `, substr(m.payload, 1, 16384), octet_length(m.payload) > 16384,
			CASE WHEN octet_length(d.reason) <= 1024 THEN d.reason END, COALESCE(octet_length(d.reason), 0) > 1024` + deliveries + deliveryScope + ` AND d.id = ?`),
		publication:       prepare(publication),
		publicationAnchor: prepare(`SELECT 1` + recipients + ` AND d.id = ?`),
		publicationPage: prepare(`SELECT d.id, CASE WHEN octet_length(s.name) <= 1024 THEN s.name END, d.state` +
			recipients + ` AND d.id > ? ORDER BY d.id LIMIT ?`),
	}
}

var sqliteInspection = makeInspectionQueries(func(q string) string { return q },
	` FROM inbox_subscriptions s WHERE s.namespace = ?`,
	` FROM inbox_deliveries d JOIN inbox_messages m ON m.sequence = d.message`, ` WHERE d.subscription = ?`, `d.message`, `d.state`,
	`SELECT sequence FROM inbox_messages WHERE namespace = ? AND message_id = ?`,
	` FROM inbox_deliveries d JOIN inbox_messages m ON m.sequence = d.message
	JOIN inbox_subscriptions s ON s.id = d.subscription AND s.namespace = m.namespace WHERE d.message = ?`)

var serverInspection = func() (out [2]inspectionQueries) {
	for _, d := range []dialect{mysql, postgres} {
		stateColumn := `d.state`
		if d == mysql {
			// MySQL's default text collation is not byte-exact.
			stateColumn = `CAST(d.state AS BINARY)`
		}
		out[d] = makeInspectionQueries(func(q string) string { return statement(q)[d] },
			` FROM inbox_subscriptions s JOIN inbox_namespaces n ON n.id = s.namespace WHERE n.namespace_key = ? AND n.namespace_id = ?`,
			` FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq`, ` WHERE d.subscription_id = ?`, `d.message_seq`, stateColumn,
			`SELECT m.seq FROM inbox_messages m JOIN inbox_namespaces n ON n.id = m.namespace
			WHERE n.namespace_key = ? AND n.namespace_id = ? AND m.message_key = ? AND m.message_id = ?`,
			` FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq
			JOIN inbox_subscriptions s ON s.id = d.subscription_id AND s.namespace = m.namespace WHERE d.message_seq = ?`)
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

func (r inspectionReader) searchSubscriptions(ctx context.Context, after string, size int, filter SubscriptionFilter) ([]SubscriptionSummary, string, error) {
	var position int64
	if after != "" {
		var err error
		position, err = r.subscription(ctx, after)
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				err = ErrInvalidCursor
			}
			return nil, "", err
		}
	}
	args := append(r.scope, position)
	query := 0
	if filter.ID != "" {
		query |= firstInspectionFilter
		args = append(args, r.id(filter.ID))
	}
	if filter.Topic != "" {
		query |= secondInspectionFilter
		args = append(args, r.id(filter.Topic))
	}
	rows, err := r.db.QueryContext(ctx, r.queries.subscriptions[query], append(args, size+1)...)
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

func (r inspectionReader) searchDeliveries(ctx context.Context, subscriptionID, after string, size int, filter DeliveryFilter) ([]DeliverySummary, string, error) {
	sub, err := r.subscription(ctx, subscriptionID)
	if err != nil {
		return nil, "", err
	}
	var position int64
	anchor := r.id(after)
	if after != "" {
		err := r.db.QueryRowContext(ctx, r.queries.deliveryPosition, sub, anchor).Scan(&position)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				err = ErrInvalidCursor
			}
			return nil, "", err
		}
	}
	args := []any{sub, position, anchor}
	query := 0
	if filter.MessageID != "" {
		query |= firstInspectionFilter
		args = append(args, r.id(filter.MessageID))
	}
	if filter.State != "" {
		query |= secondInspectionFilter
		args = append(args, filter.State)
	}
	rows, err := r.db.QueryContext(ctx, r.queries.deliveries[query], append(args, size+1)...)
	if err != nil {
		return nil, "", err
	}
	return readInspectionPage(rows, size, func(rows *sql.Rows) (DeliverySummary, string, error) {
		item, err := scanDeliveryView(rows, false)
		return item.DeliverySummary, item.ID, err
	})
}

func (r inspectionReader) listPublicationDeliveries(ctx context.Context, messageID, after string, size int) ([]PublicationDeliverySummary, string, error) {
	args := r.scope
	if r.binaryIDs {
		args = append(args, lookupKey(messageID))
	}
	var publication int64
	err := r.db.QueryRowContext(ctx, r.queries.publication, append(args, r.id(messageID))...).Scan(&publication)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", ErrPublicationNotFound
	}
	if err != nil {
		return nil, "", err
	}
	anchor := r.id(after)
	if after != "" {
		var present int
		err := r.db.QueryRowContext(ctx, r.queries.publicationAnchor, publication, anchor).Scan(&present)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", ErrInvalidCursor
		}
		if err != nil {
			return nil, "", err
		}
	}
	rows, err := r.db.QueryContext(ctx, r.queries.publicationPage, publication, anchor, size+1)
	if err != nil {
		return nil, "", err
	}
	return readInspectionPage(rows, size, func(rows *sql.Rows) (PublicationDeliverySummary, string, error) {
		var item PublicationDeliverySummary
		var subscription sql.NullString
		err := rows.Scan(&item.ID, &subscription, &item.State)
		if subscription.Valid && utf8.ValidString(subscription.String) {
			item.SubscriptionID = subscription.String
		} else {
			item.SubscriptionIDOmitted = true
		}
		return item, item.ID, err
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

func (s *SQLiteStore) SearchSubscriptions(ctx context.Context, namespace, after string, size int, filter SubscriptionFilter) ([]SubscriptionSummary, string, error) {
	return s.inspection(namespace).searchSubscriptions(ctx, after, size, filter)
}

func (s *ServerStore) SearchSubscriptions(ctx context.Context, namespace, after string, size int, filter SubscriptionFilter) ([]SubscriptionSummary, string, error) {
	return s.inspection(namespace).searchSubscriptions(ctx, after, size, filter)
}

func (s *SQLiteStore) SearchDeliveries(ctx context.Context, namespace, subscriptionID, after string, size int, filter DeliveryFilter) ([]DeliverySummary, string, error) {
	return s.inspection(namespace).searchDeliveries(ctx, subscriptionID, after, size, filter)
}

func (s *ServerStore) SearchDeliveries(ctx context.Context, namespace, subscriptionID, after string, size int, filter DeliveryFilter) ([]DeliverySummary, string, error) {
	return s.inspection(namespace).searchDeliveries(ctx, subscriptionID, after, size, filter)
}

func (s *SQLiteStore) ListPublicationDeliveries(ctx context.Context, namespace, messageID, after string, size int) ([]PublicationDeliverySummary, string, error) {
	return s.inspection(namespace).listPublicationDeliveries(ctx, messageID, after, size)
}

func (s *ServerStore) ListPublicationDeliveries(ctx context.Context, namespace, messageID, after string, size int) ([]PublicationDeliverySummary, string, error) {
	return s.inspection(namespace).listPublicationDeliveries(ctx, messageID, after, size)
}

func (s *SQLiteStore) GetDelivery(ctx context.Context, namespace, subscriptionID, deliveryID string) (DeliveryView, error) {
	return s.inspection(namespace).getDelivery(ctx, subscriptionID, deliveryID)
}

func (s *ServerStore) GetDelivery(ctx context.Context, namespace, subscriptionID, deliveryID string) (DeliveryView, error) {
	return s.inspection(namespace).getDelivery(ctx, subscriptionID, deliveryID)
}
