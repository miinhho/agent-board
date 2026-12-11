// Package inbox stores namespace-scoped messages and delivers them to durable subscriptions.
package inbox

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
)

var (
	ErrInvalidArgument     = errors.New("invalid inbox argument")
	ErrPermissionDenied    = errors.New("inbox access denied")
	ErrNotFound            = errors.New("inbox subscription not found")
	ErrPublicationNotFound = errors.New("inbox publication not found")
	ErrConflict            = errors.New("inbox identity already used for a different request")
	ErrStaleLease          = errors.New("inbox delivery lease is no longer current")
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
	Namespace      string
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
// Subscriptions are namespace-scoped and bound to their first workload and topic.
// Only their owner in that namespace can claim or settle. Settlement requires
// the originating namespace and uses the stored expiry, not the caller's.
// A claim may replace an expired lease, never a live one.
type Store interface {
	Publish(ctx context.Context, actor identity.Actor, req PublishRequest) error
	Subscribe(ctx context.Context, owner identity.Actor, req SubscribeRequest) error
	Claim(ctx context.Context, actor identity.Actor, subscriptionID string, duration time.Duration) (Delivery, bool, error)
	Ack(ctx context.Context, actor identity.Actor, lease Lease) error
	Reject(ctx context.Context, actor identity.Actor, lease Lease, reason string) error
	SearchSubscriptions(ctx context.Context, namespace, after string, size int, filter SubscriptionFilter) ([]SubscriptionSummary, string, error)
	SearchDeliveries(ctx context.Context, namespace, subscriptionID, after string, size int, filter DeliveryFilter) ([]DeliverySummary, string, error)
	ListPublicationDeliveries(ctx context.Context, namespace, messageID, after string, size int) ([]PublicationDeliverySummary, string, error)
	GetDelivery(ctx context.Context, namespace, subscriptionID, deliveryID string) (DeliveryView, error)
}

type Service struct {
	store         Store
	leaseDuration time.Duration
	admission     identity.Namespaces
	liveAdmission ScopeAdmission
	registerOwner RegistrationAdmission
}

func NewService(store Store, leaseDuration time.Duration, admission identity.Namespaces) (*Service, error) {
	if store == nil || leaseDuration <= 0 {
		return nil, ErrInvalidArgument
	}
	return &Service{store: store, leaseDuration: leaseDuration, admission: admission}, nil
}

// NewLiveService accepts actors only from its receiving authority's request check.
func NewLiveService(store Store, leaseDuration time.Duration, admission ScopeAdmission, register RegistrationAdmission) (*Service, error) {
	if store == nil || leaseDuration <= 0 || admission == nil || register == nil {
		return nil, ErrInvalidArgument
	}
	return &Service{store: store, leaseDuration: leaseDuration, liveAdmission: admission, registerOwner: register}, nil
}

func (s *Service) admitsActor(ctx context.Context, actor identity.Actor) bool {
	if !validActor(actor) {
		return false
	}
	if s.liveAdmission == nil {
		return true
	}
	admitted, _ := s.scopedAdmission(ctx, actor)
	return admitted
}

func (s *Service) Publish(ctx context.Context, actor identity.Actor, req PublishRequest) error {
	if !s.admitsActor(ctx, actor) {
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

func (s *Service) Subscribe(ctx context.Context, actor identity.Actor, req SubscribeRequest) error {
	if actor.Kind != identity.Workload || !s.admitsActor(ctx, actor) {
		return ErrPermissionDenied
	}
	if req.Topic == "" || req.SubscriptionID == "" {
		return ErrInvalidArgument
	}
	return s.store.Subscribe(ctx, actor, req)
}

// A false result with no error means there was no eligible delivery.
func (s *Service) Claim(ctx context.Context, actor identity.Actor, subscriptionID string) (Delivery, bool, error) {
	if err := s.validateConsumer(ctx, actor, subscriptionID); err != nil {
		return Delivery{}, false, err
	}
	return s.store.Claim(ctx, actor, subscriptionID, s.leaseDuration)
}

func (s *Service) Ack(ctx context.Context, actor identity.Actor, lease Lease) error {
	if err := s.validateConsumer(ctx, actor, lease.SubscriptionID); err != nil {
		return err
	}
	return s.store.Ack(ctx, actor, lease)
}

func (s *Service) Reject(ctx context.Context, actor identity.Actor, lease Lease, reason string) error {
	if err := s.validateConsumer(ctx, actor, lease.SubscriptionID); err != nil {
		return err
	}
	return s.store.Reject(ctx, actor, lease, reason)
}

func (s *Service) validateConsumer(ctx context.Context, actor identity.Actor, subscriptionID string) error {
	if actor.Kind != identity.Workload || !s.admitsActor(ctx, actor) {
		return ErrPermissionDenied
	}
	if subscriptionID == "" {
		return ErrInvalidArgument
	}
	return nil
}

func validActor(actor identity.Actor) bool {
	return actor.Namespace != "" && actor.Valid()
}
