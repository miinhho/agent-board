package gateway

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// A2ATarget identifies the registry destination, not the provider's task ID.
type A2ATarget struct {
	UpstreamID string
	Endpoint   string
}

func (s *Service) CheckA2AOperator(ctx context.Context, actor identity.Actor) error {
	return s.authorizeOperator(ctx, actor)
}

// InspectA2ATargets resolves only the capabilities requested by the trusted
// listener. Missing or non-A2A bindings have no target; invocation still needs a grant.
func (s *Service) InspectA2ATargets(ctx context.Context, actor identity.Actor, ids []string) (map[string]A2ATarget, error) {
	if err := s.CheckA2AOperator(ctx, actor); err != nil {
		return nil, err
	}
	targets := make(map[string]A2ATarget, len(ids))
	for _, id := range ids {
		if _, seen := targets[id]; seen {
			continue
		}
		if err := ValidateID(id); err != nil {
			return nil, err
		}
		target, err := s.store.InspectA2A(ctx, actor.Namespace, id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, err
		}
		targets[id] = target
	}
	return targets, nil
}
