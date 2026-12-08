// Package inbox stores tenant-scoped messages and delivers them to durable subscriptions.
package inbox

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
)

var (
	ErrInvalidArgument  = errors.New("invalid inbox argument")
	ErrPermissionDenied = errors.New("inbox access denied")
	ErrNotFound         = errors.New("inbox subscription not found")
	ErrConflict         = errors.New("inbox identity already used for a different request")
	ErrStaleLease       = errors.New("inbox delivery lease is no longer current")
)

type PublishRequest struct {
	Topic                string
	MessageID            string
	Payload              []byte
	PublisherTraceparent string
}

type SubscribeRequest struct {
	Topic          string
	SubscriptionID string
}

// ExpiresAt is informational; settlement uses the expiry from storage.
type Lease struct {
	SubscriptionID string
	DeliveryID     string
	Token          string
	ExpiresAt      time.Time
}

type Delivery struct {
	Lease
	MessageID            string
	Publisher            identity.Principal
	Payload              []byte
	PublisherTraceparent string
}

type Service struct {
	store         *sqliteStore
	leaseDuration time.Duration
	now           func() time.Time
}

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

func (s *Service) Close() error { return s.store.db.Close() }

func (s *Service) Publish(ctx context.Context, actor identity.Principal, req PublishRequest) error {
	if !validActor(actor) {
		return ErrPermissionDenied
	}
	if req.Topic == "" || req.MessageID == "" {
		return ErrInvalidArgument
	}
	if req.PublisherTraceparent != "" && !tracecontext.Parse(req.PublisherTraceparent).IsValid() {
		req.PublisherTraceparent = ""
	}
	return s.store.publish(ctx, actor, req)
}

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

// A false result with no error means there was no eligible delivery.
func (s *Service) Claim(ctx context.Context, actor identity.Principal, subscriptionID string) (Delivery, bool, error) {
	subscriptionKey, err := s.authorizeConsumer(ctx, actor, subscriptionID)
	if err != nil {
		return Delivery{}, false, err
	}
	return s.store.claim(ctx, subscriptionKey, subscriptionID, s.now, s.leaseDuration)
}

func (s *Service) Ack(ctx context.Context, actor identity.Principal, lease Lease) error {
	return s.settle(ctx, actor, lease, "acked", "")
}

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
