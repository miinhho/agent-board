package workspace

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrCreatePolicyDenied      = errors.New("workspace creation policy requires a user namespace operator")
	ErrCreatePolicyUnavailable = errors.New("workspace creation policy is missing or outside deployment limits")
	ErrCreatePolicyRevision    = errors.New("workspace creation policy revision changed")
	ErrCreatePolicyRequest     = errors.New("workspace policy request ID already used with different arguments")
)

// CreatePolicyLimits are deployment constraints, never namespace defaults.
// ApprovedCommandMaxTTL is independent of the user workspace policy.
type CreatePolicyLimits struct {
	ApprovedImages        []string
	MaxTTL                time.Duration
	ApprovedCommandMaxTTL time.Duration
}

// Validate checks deployment bounds independently of a store or operator.
func (limits CreatePolicyLimits) Validate() error {
	if len(limits.ApprovedImages) == 0 || !validPolicyTTL(limits.MaxTTL) || !validPolicyTTL(limits.ApprovedCommandMaxTTL) {
		return fmt.Errorf("%w: creation policy requires approved images and deployment TTL caps", ErrInvalidArgument)
	}
	for _, image := range limits.ApprovedImages {
		if image == "" || !safeText(image) {
			return fmt.Errorf("%w: invalid deployment-approved image", ErrInvalidArgument)
		}
	}
	return nil
}

type CreatePolicy struct {
	Revision int64 // Zero means the namespace has not set a policy.
	Config
}

type SetCreatePolicyRequest struct {
	RequestID        string
	ExpectedRevision *int64 // Required, including when the expected revision is zero.
	Policy           Config
}

type CreatePolicyReceipt struct {
	Namespace        string
	RequestID        string
	ExpectedRevision int64
	Policy           CreatePolicy
}

// PolicyStore is Workspace storage with persisted creation policy.
type PolicyStore interface {
	Store
	readCreatePolicy(context.Context, string) (CreatePolicy, error)
	writeCreatePolicy(context.Context, identity.Actor, string, int64, Config, func(Config) error) (CreatePolicyReceipt, error)
	prepareManagedCreate(context.Context, identity.Actor, CreateRequest, func(Config) (string, time.Duration, error)) (createReservation, error)
}

// PolicyService opts into persisted policy for every new create. It has no
// fallback to startup defaults.
type PolicyService struct {
	*Service
	policies PolicyStore
	operator func(context.Context, identity.Actor) (bool, error)
	validate func(Config) error
}

// NewPolicyService requires a current, exact-namespace operator decision for
// management. Store operations and provider work never hold that decision port open.
func NewPolicyService(store PolicyStore, provider Provider, limits CreatePolicyLimits, operator func(context.Context, identity.Actor) (bool, error)) (*PolicyService, error) {
	if operator == nil {
		return nil, fmt.Errorf("%w: creation policy requires an operator decision", ErrInvalidArgument)
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	approved := make(map[string]struct{}, len(limits.ApprovedImages))
	for _, image := range limits.ApprovedImages {
		approved[image] = struct{}{}
	}
	validate := func(cfg Config) error {
		if err := cfg.Validate(); err != nil {
			return err
		}
		if cfg.MaxTTL > limits.MaxTTL || !slices.Contains(cfg.AllowedImages, cfg.DefaultImage) {
			return fmt.Errorf("%w: policy requires an allowed default image and a maximum within the deployment TTL cap", ErrInvalidArgument)
		}
		for _, image := range cfg.AllowedImages {
			if _, ok := approved[image]; !ok {
				return fmt.Errorf("%w: image outside deployment bounds", ErrInvalidArgument)
			}
		}
		return nil
	}
	service := newService(store, provider, limits.ApprovedCommandMaxTTL, func(ctx context.Context, actor identity.Actor, req CreateRequest) (createReservation, error) {
		return store.prepareManagedCreate(ctx, actor, req, func(cfg Config) (string, time.Duration, error) {
			if err := validate(cfg); err != nil {
				return "", 0, ErrCreatePolicyUnavailable
			}
			return resolveCreate(req, cfg, func(image string) bool { return slices.Contains(cfg.AllowedImages, image) })
		})
	})
	return &PolicyService{Service: service, policies: store, operator: operator, validate: validate}, nil
}

func validPolicyTTL(ttl time.Duration) bool { return ttl >= time.Minute && ttl%time.Second == 0 }

func (s *PolicyService) GetCreatePolicy(ctx context.Context, actor identity.Actor) (CreatePolicy, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return CreatePolicy{}, err
	}
	return s.policies.readCreatePolicy(ctx, actor.Namespace)
}

func (s *PolicyService) SetCreatePolicy(ctx context.Context, actor identity.Actor, req SetCreatePolicyRequest) (CreatePolicyReceipt, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return CreatePolicyReceipt{}, err
	}
	if req.RequestID == "" || !safeText(req.RequestID) || req.ExpectedRevision == nil || *req.ExpectedRevision < 0 {
		return CreatePolicyReceipt{}, fmt.Errorf("%w: a request ID and expected policy revision are required", ErrInvalidArgument)
	}
	policy := req.Policy
	policy.AllowedImages = slices.Clone(policy.AllowedImages)
	slices.Sort(policy.AllowedImages)
	policy.AllowedImages = slices.Compact(policy.AllowedImages)
	return s.policies.writeCreatePolicy(ctx, actor, req.RequestID, *req.ExpectedRevision, policy, s.validate)
}

func (s *PolicyService) authorizeOperator(ctx context.Context, actor identity.Actor) error {
	if actor.Kind != identity.User || actor.SubjectID == "" {
		return ErrCreatePolicyDenied
	}
	if !identity.ValidNamespace(actor.Namespace) {
		return fmt.Errorf("%w: invalid namespace", ErrInvalidArgument)
	}
	ok, err := s.operator(ctx, actor)
	if err != nil {
		return err
	}
	if !ok {
		return ErrCreatePolicyDenied
	}
	return nil
}
