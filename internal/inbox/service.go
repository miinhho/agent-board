// Package inbox stores tenant-scoped messages and delivers them to durable subscriptions.
package inbox

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrInvalidArgument  = errors.New("invalid inbox argument")
	ErrPermissionDenied = errors.New("inbox access denied")
	ErrNotFound         = errors.New("inbox subscription not found")
	ErrConflict         = errors.New("inbox identity already used for a different request")
	ErrStaleLease       = errors.New("inbox delivery lease is no longer current")
)

// PublishRequest's MessageID is a tenant-local idempotency key. Topic is an
// application-defined routing key; Payload is stored and delivered unchanged.
type PublishRequest struct {
	Topic     string
	MessageID string
	Payload   []byte
}

// SubscribeRequest creates a named subscription owned by the calling workload.
// The subscription receives publications to its topic committed after it exists.
type SubscribeRequest struct {
	Topic          string
	SubscriptionID string
}

// Lease identifies a particular claim. ExpiresAt is informational on settlement;
// the stored expiry and token determine whether settlement is allowed.
type Lease struct {
	SubscriptionID string
	DeliveryID     string
	Token          string
	ExpiresAt      time.Time
}

// Delivery carries the original publication and the identity verified on Publish.
type Delivery struct {
	Lease
	MessageID string
	Publisher identity.Principal
	Payload   []byte
}

// Service applies Inbox authorization to a local durable store.
type Service struct {
	store         *sqliteStore
	leaseDuration time.Duration
	now           func() time.Time
}

// Open opens or creates an Inbox SQLite database at path. leaseDuration is the
// lifetime of each new claim; reopening does not change existing lease expiries.
func Open(path string, leaseDuration time.Duration) (*Service, error) {
	if path == "" || path == ":memory:" || leaseDuration <= 0 {
		return nil, ErrInvalidArgument
	}
	store, err := openSQLite(path)
	if err != nil {
		return nil, err
	}
	return &Service{store: store, leaseDuration: leaseDuration, now: time.Now}, nil
}

// Close releases this instance's database connection.
func (s *Service) Close() error { return s.store.db.Close() }

// Publish atomically stores a message and fans it out to existing subscriptions
// in the verified actor's tenant. A matching retry does not fan out again.
func (s *Service) Publish(ctx context.Context, actor identity.Principal, req PublishRequest) error {
	if !validActor(actor) {
		return ErrPermissionDenied
	}
	if req.Topic == "" || req.MessageID == "" {
		return ErrInvalidArgument
	}
	return s.store.publish(ctx, actor, req)
}

// Subscribe creates a durable subscription. A matching retry by its owner is
// harmless; an existing subscription cannot be taken over or retargeted.
func (s *Service) Subscribe(ctx context.Context, actor identity.Principal, req SubscribeRequest) error {
	if !validWorkload(actor) {
		return ErrPermissionDenied
	}
	if req.Topic == "" || req.SubscriptionID == "" {
		return ErrInvalidArgument
	}
	sub, err := s.store.subscribe(ctx, actor, req)
	if err != nil {
		return err
	}
	if sub.owner != actor.SubjectID {
		return ErrPermissionDenied
	}
	if sub.topic != req.Topic {
		return ErrConflict
	}
	return nil
}

// Claim leases the earliest eligible delivery. A false result means none was
// available. An expired lease is eligible with the same delivery ID and a new token.
func (s *Service) Claim(ctx context.Context, actor identity.Principal, subscriptionID string) (Delivery, bool, error) {
	subscriptionKey, err := s.authorizeConsumer(ctx, actor, subscriptionID)
	if err != nil {
		return Delivery{}, false, err
	}
	return s.store.claim(ctx, subscriptionKey, subscriptionID, s.now, s.leaseDuration)
}

// Ack permanently settles a delivery under its current lease.
func (s *Service) Ack(ctx context.Context, actor identity.Principal, lease Lease) error {
	return s.settle(ctx, actor, lease, "acked", "")
}

// Reject permanently settles a delivery under its current lease, recording reason.
func (s *Service) Reject(ctx context.Context, actor identity.Principal, lease Lease, reason string) error {
	return s.settle(ctx, actor, lease, "rejected", reason)
}

func (s *Service) settle(ctx context.Context, actor identity.Principal, lease Lease, state, reason string) error {
	subscriptionKey, err := s.authorizeConsumer(ctx, actor, lease.SubscriptionID)
	if err != nil {
		return err
	}
	if lease.DeliveryID == "" || lease.Token == "" {
		return ErrInvalidArgument
	}
	return s.store.settle(ctx, subscriptionKey, lease, state, reason, s.now)
}

func (s *Service) authorizeConsumer(ctx context.Context, actor identity.Principal, subscriptionID string) (int64, error) {
	if !validWorkload(actor) {
		return 0, ErrPermissionDenied
	}
	if subscriptionID == "" {
		return 0, ErrInvalidArgument
	}
	sub, err := s.store.subscription(ctx, actor.TenantID, subscriptionID)
	if err != nil {
		return 0, err
	}
	if sub.owner != actor.SubjectID {
		return 0, ErrPermissionDenied
	}
	return sub.key, nil
}

func validWorkload(actor identity.Principal) bool {
	return validActor(actor) && actor.Kind == identity.Workload
}

func validActor(actor identity.Principal) bool {
	return actor.TenantID != "" && actor.SubjectID != "" &&
		(actor.Kind == identity.User || actor.Kind == identity.Workload)
}
