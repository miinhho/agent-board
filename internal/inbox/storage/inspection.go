package storage

import (
	"context"
	"database/sql"
	"errors"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/inbox/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

type inspection struct {
	sqlite *sqlitegen.Queries
	serverQueries
}

func (r inspection) subscription(ctx context.Context, namespace, name string) (int64, error) {
	var id int64
	var err error
	switch {
	case r.sqlite != nil:
		id, err = r.sqlite.SubscriptionPosition(ctx, sqlitegen.SubscriptionPositionParams{Namespace: namespace, Name: name})
	case r.postgres != nil:
		id, err = r.postgres.SubscriptionPosition(ctx, postgresgen.SubscriptionPositionParams{
			NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace), Name: []byte(name),
		})
	default:
		id, err = r.mysql.SubscriptionPosition(ctx, mysqlgen.SubscriptionPositionParams{
			NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace), Name: []byte(name),
		})
	}
	return id, notFound(err, inbox.ErrNotFound)
}

func (r inspection) SearchSubscriptions(ctx context.Context, namespace, after string, size int, filter inbox.SubscriptionFilter) ([]inbox.SubscriptionSummary, string, error) {
	var position int64
	if after != "" {
		var err error
		position, err = r.subscription(ctx, namespace, after)
		if err != nil {
			if errors.Is(err, inbox.ErrNotFound) {
				err = inbox.ErrInvalidCursor
			}
			return nil, "", err
		}
	}
	matchName, matchTopic := filterFlag(filter.ID), filterFlag(filter.Topic)
	switch {
	case r.sqlite != nil:
		rows, err := r.sqlite.SearchSubscriptions(ctx, sqlitegen.SearchSubscriptionsParams{
			Namespace: namespace, AfterID: position, MatchName: matchName, Name: filter.ID,
			MatchTopic: matchTopic, Topic: filter.Topic, PageLimit: int64(size + 1),
		})
		return mapPage(rows, size, err, func(row sqlitegen.SearchSubscriptionsRow) (inbox.SubscriptionSummary, string) {
			return subscriptionSummary(row.Name, row.Topic, row.WorkloadID)
		})
	case r.postgres != nil:
		rows, err := r.postgres.SearchSubscriptions(ctx, postgresgen.SearchSubscriptionsParams{
			NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace), AfterID: position,
			MatchName: int32(matchName), Name: []byte(filter.ID), MatchTopic: int32(matchTopic), Topic: []byte(filter.Topic), PageLimit: int32(size + 1),
		})
		return mapPage(rows, size, err, func(row postgresgen.SearchSubscriptionsRow) (inbox.SubscriptionSummary, string) {
			return subscriptionSummary(string(row.Name), row.Topic, row.WorkloadID)
		})
	default:
		rows, err := r.mysql.SearchSubscriptions(ctx, mysqlgen.SearchSubscriptionsParams{
			NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace), AfterID: position,
			MatchName: matchName, Name: []byte(filter.ID), MatchTopic: matchTopic, Topic: []byte(filter.Topic), Limit: int32(size + 1),
		})
		return mapPage(rows, size, err, func(row mysqlgen.SearchSubscriptionsRow) (inbox.SubscriptionSummary, string) {
			return subscriptionSummary(string(row.Name), mysqlBytes(row.Topic), mysqlBytes(row.WorkloadID))
		})
	}
}

func (r inspection) deliveryPosition(ctx context.Context, sub int64, after string) (int64, error) {
	if after == "" {
		return 0, nil
	}
	var position int64
	var err error
	switch {
	case r.sqlite != nil:
		position, err = r.sqlite.DeliveryPosition(ctx, sqlitegen.DeliveryPositionParams{Subscription: sub, ID: after})
	case r.postgres != nil:
		position, err = r.postgres.DeliveryPosition(ctx, postgresgen.DeliveryPositionParams{SubscriptionID: sub, ID: []byte(after)})
	default:
		position, err = r.mysql.DeliveryPosition(ctx, mysqlgen.DeliveryPositionParams{SubscriptionID: sub, ID: []byte(after)})
	}
	return position, notFound(err, inbox.ErrInvalidCursor)
}

func (r inspection) SearchDeliveries(ctx context.Context, namespace, subscriptionID, after string, size int, filter inbox.DeliveryFilter) ([]inbox.DeliverySummary, string, error) {
	sub, err := r.subscription(ctx, namespace, subscriptionID)
	if err != nil {
		return nil, "", err
	}
	position, err := r.deliveryPosition(ctx, sub, after)
	if err != nil {
		return nil, "", err
	}
	matchMessage, matchState := filterFlag(filter.MessageID), filterFlag(filter.State)
	switch {
	case r.sqlite != nil:
		rows, err := r.sqlite.SearchDeliveries(ctx, sqlitegen.SearchDeliveriesParams{
			Subscription: sub, AfterSequence: position, AfterID: after, MatchMessageID: matchMessage,
			MessageID: filter.MessageID, MatchState: matchState, DeliveryState: filter.State, PageLimit: int64(size + 1),
		})
		return mapPage(rows, size, err, func(row sqlitegen.SearchDeliveriesRow) (inbox.DeliverySummary, string) {
			return deliverySummary(row.ID, row.MessageID, row.PublisherID, row.PublisherKind, row.State), row.ID
		})
	case r.postgres != nil:
		rows, err := r.postgres.SearchDeliveries(ctx, postgresgen.SearchDeliveriesParams{
			SubscriptionID: sub, AfterSequence: position, AfterID: []byte(after), MatchMessageID: int32(matchMessage),
			MessageID: []byte(filter.MessageID), MatchState: int32(matchState), DeliveryState: filter.State, PageLimit: int32(size + 1),
		})
		return mapPage(rows, size, err, func(row postgresgen.SearchDeliveriesRow) (inbox.DeliverySummary, string) {
			id := string(row.ID)
			return deliverySummary(id, row.MessageID, row.PublisherID, row.PublisherKind, row.State), id
		})
	default:
		rows, err := r.mysql.SearchDeliveries(ctx, mysqlgen.SearchDeliveriesParams{
			SubscriptionID: sub, AfterSequence: position, AfterID: []byte(after), MatchMessageID: matchMessage,
			MessageID: []byte(filter.MessageID), MatchState: matchState, DeliveryState: []byte(filter.State), Limit: int32(size + 1),
		})
		return mapPage(rows, size, err, func(row mysqlgen.SearchDeliveriesRow) (inbox.DeliverySummary, string) {
			id := string(row.ID)
			return deliverySummary(id, mysqlBytes(row.MessageID), mysqlBytes(row.PublisherID), row.PublisherKind, row.State), id
		})
	}
}

func (r inspection) publication(ctx context.Context, namespace, message string) (int64, error) {
	var sequence int64
	var err error
	switch {
	case r.sqlite != nil:
		sequence, err = r.sqlite.Publication(ctx, sqlitegen.PublicationParams{Namespace: namespace, MessageID: message})
	case r.postgres != nil:
		sequence, err = r.postgres.Publication(ctx, postgresgen.PublicationParams{
			NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace), MessageKey: lookupKey(message), MessageID: []byte(message),
		})
	default:
		sequence, err = r.mysql.Publication(ctx, mysqlgen.PublicationParams{
			NamespaceKey: lookupKey(namespace), NamespaceID: []byte(namespace), MessageKey: lookupKey(message), MessageID: []byte(message),
		})
	}
	return sequence, notFound(err, inbox.ErrPublicationNotFound)
}

func (r inspection) publicationAnchor(ctx context.Context, sequence int64, after string) error {
	if after == "" {
		return nil
	}
	var err error
	switch {
	case r.sqlite != nil:
		_, err = r.sqlite.PublicationAnchor(ctx, sqlitegen.PublicationAnchorParams{MessageSequence: sequence, ID: after})
	case r.postgres != nil:
		_, err = r.postgres.PublicationAnchor(ctx, postgresgen.PublicationAnchorParams{MessageSequence: sequence, ID: []byte(after)})
	default:
		_, err = r.mysql.PublicationAnchor(ctx, mysqlgen.PublicationAnchorParams{MessageSequence: sequence, ID: []byte(after)})
	}
	return notFound(err, inbox.ErrInvalidCursor)
}

func (r inspection) ListPublicationDeliveries(ctx context.Context, namespace, messageID, after string, size int) ([]inbox.PublicationDeliverySummary, string, error) {
	sequence, err := r.publication(ctx, namespace, messageID)
	if err != nil {
		return nil, "", err
	}
	if err := r.publicationAnchor(ctx, sequence, after); err != nil {
		return nil, "", err
	}
	switch {
	case r.sqlite != nil:
		rows, err := r.sqlite.PublicationPage(ctx, sqlitegen.PublicationPageParams{MessageSequence: sequence, AfterID: after, PageLimit: int64(size + 1)})
		return mapPage(rows, size, err, func(row sqlitegen.PublicationPageRow) (inbox.PublicationDeliverySummary, string) {
			return publicationDeliverySummary(row.ID, row.SubscriptionName, row.State)
		})
	case r.postgres != nil:
		rows, err := r.postgres.PublicationPage(ctx, postgresgen.PublicationPageParams{MessageSequence: sequence, AfterID: []byte(after), PageLimit: int32(size + 1)})
		return mapPage(rows, size, err, func(row postgresgen.PublicationPageRow) (inbox.PublicationDeliverySummary, string) {
			return publicationDeliverySummary(string(row.ID), row.SubscriptionName, row.State)
		})
	default:
		rows, err := r.mysql.PublicationPage(ctx, mysqlgen.PublicationPageParams{MessageSequence: sequence, AfterID: []byte(after), Limit: int32(size + 1)})
		return mapPage(rows, size, err, func(row mysqlgen.PublicationPageRow) (inbox.PublicationDeliverySummary, string) {
			return publicationDeliverySummary(string(row.ID), mysqlBytes(row.SubscriptionName), row.State)
		})
	}
}

func (r inspection) GetDelivery(ctx context.Context, namespace, subscriptionID, deliveryID string) (inbox.DeliveryView, error) {
	sub, err := r.subscription(ctx, namespace, subscriptionID)
	if err != nil {
		return inbox.DeliveryView{}, err
	}
	var view inbox.DeliveryView
	switch {
	case r.sqlite != nil:
		var row sqlitegen.GetDeliveryRow
		row, err = r.sqlite.GetDelivery(ctx, sqlitegen.GetDeliveryParams{Subscription: sub, ID: deliveryID})
		if err == nil {
			view = inbox.DeliveryView{
				DeliverySummary: deliverySummary(row.ID, row.MessageID, row.PublisherID, row.PublisherKind, row.State),
				PayloadPreview:  row.PayloadPreview, PayloadTruncated: row.PayloadTruncated != 0,
				RejectionReason: string(row.RejectionReason), RejectionReasonOmitted: row.RejectionReasonOmitted != 0,
			}
		}
	case r.postgres != nil:
		var row postgresgen.GetDeliveryRow
		row, err = r.postgres.GetDelivery(ctx, postgresgen.GetDeliveryParams{SubscriptionID: sub, ID: []byte(deliveryID)})
		if err == nil {
			view = inbox.DeliveryView{
				DeliverySummary: deliverySummary(string(row.ID), row.MessageID, row.PublisherID, row.PublisherKind, row.State),
				PayloadPreview:  row.PayloadPreview, PayloadTruncated: row.PayloadTruncated != 0,
				RejectionReason: string(row.RejectionReason), RejectionReasonOmitted: row.RejectionReasonOmitted != 0,
			}
		}
	default:
		var row mysqlgen.GetDeliveryRow
		row, err = r.mysql.GetDelivery(ctx, mysqlgen.GetDeliveryParams{SubscriptionID: sub, ID: []byte(deliveryID)})
		if err == nil {
			view = inbox.DeliveryView{
				DeliverySummary: deliverySummary(string(row.ID), mysqlBytes(row.MessageID), mysqlBytes(row.PublisherID), row.PublisherKind, row.State),
				PayloadPreview:  mysqlBytes(row.PayloadPreview), PayloadTruncated: row.PayloadTruncated != 0,
				RejectionReason: string(mysqlBytes(row.RejectionReason)), RejectionReasonOmitted: row.RejectionReasonOmitted != 0,
			}
		}
	}
	return view, notFound(err, inbox.ErrNotFound)
}

func notFound(err, missing error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return missing
	}
	return err
}

func filterFlag(value string) int64 {
	if value != "" {
		return 1
	}
	return 0
}

func mapPage[R, T any](rows []R, limit int, err error, convert func(R) (T, string)) ([]T, string, error) {
	if err != nil || len(rows) == 0 {
		return nil, "", err
	}
	items := make([]T, min(limit, len(rows)))
	var last string
	for i := range items {
		items[i], last = convert(rows[i])
	}
	if len(rows) <= limit {
		last = ""
	}
	return items, last, nil
}

func subscriptionSummary(id string, topic, owner []byte) (inbox.SubscriptionSummary, string) {
	return inbox.SubscriptionSummary{
		ID: id, Topic: string(topic), WorkloadID: string(owner), TopicOmitted: topic == nil, WorkloadIDOmitted: owner == nil,
	}, id
}

func deliverySummary(id string, message, publisher []byte, kind, state string) inbox.DeliverySummary {
	return inbox.DeliverySummary{
		ID: id, MessageID: string(message), MessageIDOmitted: message == nil, PublisherIDOmitted: publisher == nil,
		Publisher: identity.Principal{SubjectID: string(publisher), Kind: identity.Kind(kind)}, State: state,
	}
}

func publicationDeliverySummary(id string, subscription []byte, state string) (inbox.PublicationDeliverySummary, string) {
	item := inbox.PublicationDeliverySummary{ID: id, State: state}
	if subscription != nil && utf8.Valid(subscription) {
		item.SubscriptionID = string(subscription)
	} else {
		item.SubscriptionIDOmitted = true
	}
	return item, id
}

// The MySQL generator cannot infer the result of a binary cast. The driver
// returns these fields as binary values, or nil for an omitted field.
func mysqlBytes(value any) []byte {
	switch value := value.(type) {
	case nil:
		return nil
	case []byte:
		return value
	default:
		return []byte(value.(string))
	}
}
