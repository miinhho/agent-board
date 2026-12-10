package inbox

import (
	"context"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const MaxSubscriptionIDBytes = 1024

type SubscriptionSummary struct {
	ID, Topic, WorkloadID           string
	TopicOmitted, WorkloadIDOmitted bool
}

type DeliverySummary struct {
	ID, MessageID, State                 string
	Publisher                            identity.Principal
	MessageIDOmitted, PublisherIDOmitted bool
}

type DeliveryView struct {
	DeliverySummary
	PayloadPreview         []byte
	PayloadTruncated       bool
	RejectionReason        string
	RejectionReasonOmitted bool
}

func (s *Service) isOperator(actor identity.Actor) bool {
	return validActor(actor) && actor.Kind == identity.User && s.admission.IsOperator(actor)
}

func (s *Service) RegisterSubscription(ctx context.Context, actor identity.Actor, req SubscribeRequest, workloadID string) error {
	if !s.isOperator(actor) {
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

func (s *Service) ListSubscriptions(ctx context.Context, actor identity.Actor, after string, size int) ([]SubscriptionSummary, string, error) {
	if !s.isOperator(actor) {
		return nil, "", ErrPermissionDenied
	}
	size, ok := inspectionPageSize(size)
	if !ok || len(after) > MaxSubscriptionIDBytes {
		return nil, "", ErrInvalidArgument
	}
	return s.store.ListSubscriptions(ctx, actor.Namespace, after, size)
}

func (s *Service) ListDeliveries(ctx context.Context, actor identity.Actor, subscriptionID, after string, size int) ([]DeliverySummary, string, error) {
	if !s.isOperator(actor) {
		return nil, "", ErrPermissionDenied
	}
	size, ok := inspectionPageSize(size)
	if !ok || !validSubscriptionID(subscriptionID) {
		return nil, "", ErrInvalidArgument
	}
	return s.store.ListDeliveries(ctx, actor.Namespace, subscriptionID, after, size)
}

func (s *Service) GetDelivery(ctx context.Context, actor identity.Actor, subscriptionID, deliveryID string) (DeliveryView, error) {
	if !s.isOperator(actor) {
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
