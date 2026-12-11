package inbox

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

var ErrAuthorityUnavailable = errors.New("inbox Access authority unavailable")
var ErrConsumerMismatch = errors.New("inbox workload credential mismatch")

// ScopeAdmission resolves a bearer against the current, pinned authority.
// The result must carry the authenticated actor's namespace and operator role.
type ScopeAdmission func(ctx context.Context, bearer, namespace string) (actor identity.Actor, operator bool, err error)

type scopedDecisionKey struct{}

type scopedDecision struct {
	service  *Service
	actor    identity.Actor
	operator bool
}

// AdmitScope attests the caller for a single operation on this service.
func (s *Service) AdmitScope(ctx context.Context, bearer, namespace string) (context.Context, identity.Actor, error) {
	if bearer == "" {
		return nil, identity.Actor{}, auth.ErrUnauthenticated
	}
	actor, operator, err := s.liveAdmission(ctx, bearer, namespace)
	if err != nil {
		return nil, identity.Actor{}, err
	}
	if actor.Namespace != namespace || !identity.ValidNamespace(namespace) || !actor.Valid() {
		return nil, identity.Actor{}, ErrAuthorityUnavailable
	}
	return context.WithValue(ctx, scopedDecisionKey{}, scopedDecision{s, actor, operator}), actor, nil
}

// AdmittedActor reads the caller attested for this service by AdmitScope.
func (s *Service) AdmittedActor(ctx context.Context) (identity.Actor, error) {
	decision, ok := ctx.Value(scopedDecisionKey{}).(scopedDecision)
	if !ok || decision.service != s {
		return identity.Actor{}, auth.ErrUnauthenticated
	}
	return decision.actor, nil
}

func (s *Service) scopedAdmission(ctx context.Context, actor identity.Actor) (admitted, operator bool) {
	decision, ok := ctx.Value(scopedDecisionKey{}).(scopedDecision)
	match := ok && decision.service == s && decision.actor == actor
	return match, match && decision.operator
}

// DeliveryCaller carries the scope and expected consumer for one operation.
// Authenticated is used only by configured services, where callers are already
// authenticated by their local or transport boundary. Live services use Bearer.
type DeliveryCaller struct {
	Namespace     string
	Bearer        string
	Authenticated identity.Actor
	Expected      identity.Principal // zero when the caller has no consumer pin
}

// Delivery verifies the current caller and consumer pin before allowing a lease
// operation. Resolve it again for every claim, acknowledgement, or rejection.
func (s *Service) Delivery(ctx context.Context, caller DeliveryCaller) (DeliveryConsumer, error) {
	actor := caller.Authenticated
	if s.liveAdmission != nil {
		var err error
		ctx, actor, err = s.AdmitScope(ctx, caller.Bearer, caller.Namespace)
		if err != nil {
			return DeliveryConsumer{}, err
		}
	}
	if caller.Expected != (identity.Principal{}) && caller.Expected != actor.Principal {
		return DeliveryConsumer{}, ErrConsumerMismatch
	}
	if actor.Namespace != caller.Namespace || actor.Kind != identity.Workload || !s.admitsActor(ctx, actor) {
		return DeliveryConsumer{}, ErrPermissionDenied
	}
	return DeliveryConsumer{service: s, ctx: ctx, actor: actor}, nil
}

// DeliveryConsumer binds the verified consumer to its operation context.
type DeliveryConsumer struct {
	service *Service
	ctx     context.Context
	actor   identity.Actor
}

func (c DeliveryConsumer) Claim(subscriptionID string) (Delivery, bool, error) {
	return c.service.Claim(c.ctx, c.actor, subscriptionID)
}

func (c DeliveryConsumer) Ack(lease Lease) error {
	return c.service.Ack(c.ctx, c.actor, lease)
}

func (c DeliveryConsumer) Reject(lease Lease, reason string) error {
	return c.service.Reject(c.ctx, c.actor, lease, reason)
}
