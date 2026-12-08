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

// Store publishes a message and its deliveries atomically. Repeating a
// publication or subscription with the same identity and contents is a no-op.
// A publication retains its first publisher trace, including an absent one.
// Subscriptions are tenant-scoped and bound to their first workload and topic.
// Only their owner can claim or settle; settlement checks the stored lease,
// not the caller's expiry. A claim may replace an expired lease, never a live one.
type Store interface {
	Publish(ctx context.Context, actor identity.Principal, req PublishRequest) error
	Subscribe(ctx context.Context, actor identity.Principal, req SubscribeRequest) error
	Claim(ctx context.Context, actor identity.Principal, subscriptionID string, duration time.Duration) (Delivery, bool, error)
	Ack(ctx context.Context, actor identity.Principal, lease Lease) error
	Reject(ctx context.Context, actor identity.Principal, lease Lease, reason string) error
}

type Service struct {
	store         Store
	leaseDuration time.Duration
}

func NewService(store Store, leaseDuration time.Duration) (*Service, error) {
	if store == nil || leaseDuration <= 0 {
		return nil, ErrInvalidArgument
	}
	return &Service{store: store, leaseDuration: leaseDuration}, nil
}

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
	return s.store.Publish(ctx, actor, req)
}

func (s *Service) Subscribe(ctx context.Context, actor identity.Principal, req SubscribeRequest) error {
	if !validWorkload(actor) {
		return ErrPermissionDenied
	}
	if req.Topic == "" || req.SubscriptionID == "" {
		return ErrInvalidArgument
	}
	return s.store.Subscribe(ctx, actor, req)
}

// A false result with no error means there was no eligible delivery.
func (s *Service) Claim(ctx context.Context, actor identity.Principal, subscriptionID string) (Delivery, bool, error) {
	if err := validateConsumer(actor, subscriptionID); err != nil {
		return Delivery{}, false, err
	}
	return s.store.Claim(ctx, actor, subscriptionID, s.leaseDuration)
}

func (s *Service) Ack(ctx context.Context, actor identity.Principal, lease Lease) error {
	if err := validateConsumer(actor, lease.SubscriptionID); err != nil {
		return err
	}
	return s.store.Ack(ctx, actor, lease)
}

func (s *Service) Reject(ctx context.Context, actor identity.Principal, lease Lease, reason string) error {
	if err := validateConsumer(actor, lease.SubscriptionID); err != nil {
		return err
	}
	return s.store.Reject(ctx, actor, lease, reason)
}

func validateConsumer(actor identity.Principal, subscriptionID string) error {
	if !validWorkload(actor) {
		return ErrPermissionDenied
	}
	if subscriptionID == "" {
		return ErrInvalidArgument
	}
	return nil
}

func validWorkload(actor identity.Principal) bool {
	return validActor(actor) && actor.Kind == identity.Workload
}

func validActor(actor identity.Principal) bool {
	return actor.TenantID != "" && actor.SubjectID != "" &&
		(actor.Kind == identity.User || actor.Kind == identity.Workload)
}
