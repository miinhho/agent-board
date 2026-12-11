package inbox

import (
	"context"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const MaxSubscriptionIDBytes = 1024

var ErrInvalidCursor = fmt.Errorf("%w: invalid inbox cursor", ErrInvalidArgument)

type SubscriptionFilter struct {
	ID, Topic string
}

type DeliveryFilter struct {
	MessageID, State string
}

type SubscriptionSummary struct {
	ID, Topic, WorkloadID           string
	TopicOmitted, WorkloadIDOmitted bool
}

type DeliverySummary struct {
	ID, MessageID, State                 string
	Publisher                            identity.Principal
	MessageIDOmitted, PublisherIDOmitted bool
}

type PublicationDeliverySummary struct {
	ID, SubscriptionID, State string
	SubscriptionIDOmitted     bool
}

type DeliveryView struct {
	DeliverySummary
	PayloadPreview         []byte
	PayloadTruncated       bool
	RejectionReason        string
	RejectionReasonOmitted bool
}

func (s *Service) isOperator(ctx context.Context, actor identity.Actor) bool {
	if actor.Kind != identity.User || !validActor(actor) {
		return false
	}
	if s.liveAdmission == nil {
		return s.admission.IsOperator(actor)
	}
	admitted, operator := s.scopedAdmission(ctx, actor)
	return admitted && operator
}

func (s *Service) RegisterSubscription(ctx context.Context, actor identity.Actor, req SubscribeRequest, workloadID string) error {
	if s.liveAdmission != nil || !s.isOperator(ctx, actor) {
		return ErrPermissionDenied
	}
	if !validSubscriptionID(req.SubscriptionID) || req.Topic == "" || workloadID == "" {
		return ErrInvalidArgument
	}
	owner, err := s.admission.Admit(actor.Namespace, identity.Principal{Kind: identity.Workload, SubjectID: workloadID})
	if err != nil {
		return ErrPermissionDenied
	}
	// The operator authorizes this assignment; the owner value only identifies
	// who can consume the subscription after registration.
	return s.store.Subscribe(ctx, owner, req)
}

// RegistrationAdmission checks the current operator and requested owner together.
type RegistrationAdmission func(ctx context.Context, bearer, namespace, workloadID string) (identity.Actor, error)

func (s *Service) RegisterLiveSubscription(ctx context.Context, bearer, namespace, workloadID string, req SubscribeRequest) error {
	if s.registerOwner == nil {
		return ErrPermissionDenied
	}
	owner, err := s.registerOwner(ctx, bearer, namespace, workloadID)
	if err != nil {
		return err
	}
	if !validActor(owner) || owner.Namespace != namespace || owner.Kind != identity.Workload || owner.SubjectID != workloadID {
		return ErrAuthorityUnavailable
	}
	if !validSubscriptionID(req.SubscriptionID) || req.Topic == "" {
		return ErrInvalidArgument
	}
	return s.store.Subscribe(ctx, owner, req)
}

func (s *Service) ListSubscriptions(ctx context.Context, actor identity.Actor, after string, size int) ([]SubscriptionSummary, string, error) {
	return s.SearchSubscriptions(ctx, actor, after, size, SubscriptionFilter{})
}

func (s *Service) SearchSubscriptions(ctx context.Context, actor identity.Actor, after string, size int, filter SubscriptionFilter) ([]SubscriptionSummary, string, error) {
	if !s.isOperator(ctx, actor) {
		return nil, "", ErrPermissionDenied
	}
	size, ok := inspectionPageSize(size)
	if len(after) > MaxSubscriptionIDBytes {
		return nil, "", ErrInvalidCursor
	}
	if !ok || len(filter.ID) > MaxSubscriptionIDBytes {
		return nil, "", ErrInvalidArgument
	}
	return s.store.SearchSubscriptions(ctx, actor.Namespace, after, size, filter)
}

func (s *Service) ListDeliveries(ctx context.Context, actor identity.Actor, subscriptionID, after string, size int) ([]DeliverySummary, string, error) {
	return s.SearchDeliveries(ctx, actor, subscriptionID, after, size, DeliveryFilter{})
}

func (s *Service) SearchDeliveries(ctx context.Context, actor identity.Actor, subscriptionID, after string, size int, filter DeliveryFilter) ([]DeliverySummary, string, error) {
	if !s.isOperator(ctx, actor) {
		return nil, "", ErrPermissionDenied
	}
	size, ok := inspectionPageSize(size)
	if !ok || !validSubscriptionID(subscriptionID) {
		return nil, "", ErrInvalidArgument
	}
	switch filter.State {
	case "", "pending", "acked", "rejected":
	default:
		return nil, "", ErrInvalidArgument
	}
	return s.store.SearchDeliveries(ctx, actor.Namespace, subscriptionID, after, size, filter)
}

func (s *Service) ListPublicationDeliveries(ctx context.Context, actor identity.Actor, messageID, after string, size int) ([]PublicationDeliverySummary, string, error) {
	if !s.isOperator(ctx, actor) {
		return nil, "", ErrPermissionDenied
	}
	size, ok := inspectionPageSize(size)
	if !ok || messageID == "" {
		return nil, "", ErrInvalidArgument
	}
	if len(after) > 32 {
		return nil, "", ErrInvalidCursor
	}
	return s.store.ListPublicationDeliveries(ctx, actor.Namespace, messageID, after, size)
}

func (s *Service) GetDelivery(ctx context.Context, actor identity.Actor, subscriptionID, deliveryID string) (DeliveryView, error) {
	if !s.isOperator(ctx, actor) {
		return DeliveryView{}, ErrPermissionDenied
	}
	if !validSubscriptionID(subscriptionID) || deliveryID == "" {
		return DeliveryView{}, ErrInvalidArgument
	}
	return s.store.GetDelivery(ctx, actor.Namespace, subscriptionID, deliveryID)
}

func inspectionPageSize(size int) (int, bool) {
	if size == 0 {
		return 50, true
	}
	return size, size > 0 && size <= 100
}

func validSubscriptionID(id string) bool {
	return id != "" && len(id) <= MaxSubscriptionIDBytes
}
