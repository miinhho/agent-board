package workspace

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrUnauthorized     = errors.New("workspace requires an authenticated end user")
	ErrNotFound         = errors.New("workspace not found")
	ErrInvalidArgument  = errors.New("invalid workspace argument")
	ErrCreateConflict   = errors.New("workspace create operation ID already used with different arguments")
	ErrCreateRejected   = errors.New("workspace provider rejected creation without creating a sandbox")
	ErrCreateUnknown    = errors.New("workspace creation outcome unknown; reuse the same operation ID to check")
	ErrProviderMismatch = errors.New("workspace database belongs to a different provider")
	ErrProviderUnpinned = errors.New("populated workspace database has no recorded provider origin")
)

// Provider resolves and operates on an external sandbox. Create must set a
// finite provider TTL and associate the reference with the resulting sandbox.
// Create returns ErrCreateRejected only when no sandbox was created.
// Find returns ErrNotFound when the provider cannot locate that reference.
// Get, Delete, and Run return ErrNotFound for an absent sandbox.
// A cancelled Run call does not imply that the program stopped.
type Provider interface {
	Create(ctx context.Context, reference, image string, ttl time.Duration) (Runtime, error)
	Find(ctx context.Context, reference string) (Runtime, error)
	Get(ctx context.Context, providerID string) (Runtime, error)
	Delete(ctx context.Context, providerID string) error
	Run(ctx context.Context, providerID string, command Command) (RunResult, error)
}

type Runtime struct {
	ID        string
	State     string
	ExpiresAt time.Time
}

// Store owns the atomic reservation of a create operation and its sandbox binding.
// Both find methods return ErrNotFound for a missing record.
type Store interface {
	FindOperation(ctx context.Context, actor identity.Actor, operationID string) (Record, error)
	Reserve(ctx context.Context, record Record) (bool, error)
	ReleaseReservation(ctx context.Context, id string) error
	Bind(ctx context.Context, id string, runtime Runtime) (time.Time, error)
	FindWorkspace(ctx context.Context, actor identity.Actor, id string) (Record, error)
	ListWorkspaces(ctx context.Context, actor identity.Actor, after string, limit int) ([]Summary, string, error)
	MarkDeleted(ctx context.Context, id string) error
	// ReserveCommand permits submission only for the caller that inserts the
	// reservation; a prior stop fence and a prior reservation both return false.
	ReserveCommand(ctx context.Context, workspaceID, attemptID string) (bool, error)
	// BindCommand saves the first handle and reports any stop requested while
	// the handle was pending. Missing, already-bound, and exited rows are refused.
	BindCommand(ctx context.Context, workspaceID, attemptID, handle string) (stopping bool, err error)
	// StopCommand fences an unreserved attempt, or preserves the existing
	// command's handle and exit evidence while retaining its stop request.
	StopCommand(ctx context.Context, workspaceID, attemptID string) (handle string, exited bool, err error)
	CommandExited(ctx context.Context, workspaceID, attemptID string) error
}

type Record struct {
	ID         string
	Owner      identity.Actor
	Request    CreateRequest
	Image      string
	ProviderID string
	ExpiresAt  time.Time
	Deleted    bool
}

// Config is the operator's image and lifetime policy. The default image is always allowed.
type Config struct {
	DefaultImage  string
	AllowedImages []string
	DefaultTTL    time.Duration
	MaxTTL        time.Duration
}

// Validate checks the policy without opening a store or contacting a provider.
func (cfg Config) Validate() error {
	if cfg.DefaultImage == "" || !safeText(cfg.DefaultImage) {
		return fmt.Errorf("%w: a default image is required", ErrInvalidArgument)
	}
	if cfg.DefaultTTL < time.Minute || cfg.DefaultTTL%time.Second != 0 || cfg.MaxTTL%time.Second != 0 || cfg.MaxTTL < cfg.DefaultTTL {
		return fmt.Errorf("%w: configure whole-second TTLs with default at least 60 seconds and at most maximum", ErrInvalidArgument)
	}
	for _, image := range cfg.AllowedImages {
		if image == "" || !safeText(image) {
			return fmt.Errorf("%w: allowed images must be nonempty", ErrInvalidArgument)
		}
	}
	return nil
}

// CreateRequest identifies one operation scoped to the current namespace and user.
// An empty Image or zero TTL selects the respective configured default.
type CreateRequest struct {
	OperationID string
	Image       string
	TTL         time.Duration
}

// Workspace exposes current runtime state but not the provider's reference.
type Workspace struct {
	ID        string
	Image     string
	State     string
	ExpiresAt time.Time
}

type Command struct {
	Argv      []string
	Env       map[string]string
	AttemptID string
}

// RunResult is a reported program exit, including nonzero exit status.
type RunResult struct {
	ExitCode int
}

type Service struct {
	store         Store
	provider      Provider
	prepareCreate func(context.Context, identity.Actor, CreateRequest) (CreateReservation, error)
	maxTTL        time.Duration
	observerGate  sync.Mutex
	observers     sync.WaitGroup
	lifetime      context.Context
	stopObservers context.CancelFunc
}

// CreateReservation is the persisted result of preparing a Workspace create.
// Only a fresh reservation permits submitting the requested provider mutation.
type CreateReservation struct {
	Record Record
	TTL    time.Duration
	Fresh  bool
}

func NewService(store Store, provider Provider, cfg Config) (*Service, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	images := make(map[string]struct{}, len(cfg.AllowedImages)+1)
	images[cfg.DefaultImage] = struct{}{}
	for _, image := range cfg.AllowedImages {
		images[image] = struct{}{}
	}
	return newService(store, provider, cfg.MaxTTL, func(ctx context.Context, actor identity.Actor, req CreateRequest) (CreateReservation, error) {
		return prepareStaticCreate(ctx, store, actor, req, cfg, images)
	}), nil
}

func newService(store Store, provider Provider, commandMaxTTL time.Duration, prepare func(context.Context, identity.Actor, CreateRequest) (CreateReservation, error)) *Service {
	life, stop := context.WithCancel(context.Background())
	return &Service{store: store, provider: provider, prepareCreate: prepare, maxTTL: commandMaxTTL, lifetime: life, stopObservers: stop}
}

// StopObservers drains command observations before their backing store closes.
func (s *Service) StopObservers() {
	s.observerGate.Lock()
	s.stopObservers()
	s.observerGate.Unlock()
	s.observers.Wait()
}

func (s *Service) Create(ctx context.Context, actor identity.Actor, req CreateRequest) (Workspace, error) {
	if err := authorize(actor); err != nil {
		return Workspace{}, err
	}
	if req.OperationID == "" || !safeText(req.OperationID) {
		return Workspace{}, fmt.Errorf("%w: an operation ID is required", ErrInvalidArgument)
	}
	reservation, err := s.prepareCreate(ctx, actor, req)
	if err != nil {
		return Workspace{}, err
	}
	record := reservation.Record
	if !reservation.Fresh {
		return s.replayCreate(ctx, record, req)
	}

	// Never resubmit an ambiguous create; the provider TTL bounds orphan lifetime.
	runtime, err := s.provider.Create(ctx, record.ID, record.Image, reservation.TTL)
	if errors.Is(err, ErrCreateRejected) {
		// Persist a known rejection even if the request was canceled after the reply.
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if releaseErr := s.store.ReleaseReservation(releaseCtx, record.ID); releaseErr != nil {
			return Workspace{}, fmt.Errorf("provider rejected workspace creation (%v), but reservation release failed: %w", err, releaseErr)
		}
		return Workspace{}, err
	}
	if err != nil {
		return Workspace{}, fmt.Errorf("%w: %w", ErrCreateUnknown, err)
	}
	return s.bindCreate(ctx, record, runtime)
}

func prepareStaticCreate(ctx context.Context, store Store, actor identity.Actor, req CreateRequest, cfg Config, images map[string]struct{}) (CreateReservation, error) {
	record, err := store.FindOperation(ctx, actor, req.OperationID)
	if err == nil {
		return CreateReservation{Record: record}, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return CreateReservation{}, err
	}
	image, ttl, err := resolveCreate(req, cfg, func(image string) bool {
		_, ok := images[image]
		return ok
	})
	if err != nil {
		return CreateReservation{}, err
	}
	record = Record{ID: rand.Text(), Owner: actor, Request: req, Image: image}
	for {
		reserved, err := store.Reserve(ctx, record)
		if err != nil {
			return CreateReservation{}, err
		}
		if reserved {
			return CreateReservation{Record: record, TTL: ttl, Fresh: true}, nil
		}
		existing, err := store.FindOperation(ctx, actor, req.OperationID)
		if errors.Is(err, ErrNotFound) {
			// The competing create was rejected and released its reservation.
			continue
		}
		return CreateReservation{Record: existing}, err
	}
}

func resolveCreate(req CreateRequest, cfg Config, allows func(string) bool) (string, time.Duration, error) {
	image := req.Image
	if image == "" {
		image = cfg.DefaultImage
	}
	if !allows(image) {
		return "", 0, fmt.Errorf("%w: image is not allowed", ErrInvalidArgument)
	}
	ttl := req.TTL
	if ttl == 0 {
		ttl = cfg.DefaultTTL
	}
	if ttl < time.Minute || ttl > cfg.MaxTTL || ttl%time.Second != 0 {
		return "", 0, fmt.Errorf("%w: TTL must be whole seconds from 60 seconds through the configured maximum", ErrInvalidArgument)
	}
	return image, ttl, nil
}

func (s *Service) replayCreate(ctx context.Context, record Record, req CreateRequest) (Workspace, error) {
	if record.Request != req {
		return Workspace{}, ErrCreateConflict
	}
	if record.ProviderID != "" {
		return s.get(ctx, record)
	}
	runtime, err := s.provider.Find(ctx, record.ID)
	if errors.Is(err, ErrNotFound) {
		return Workspace{}, ErrCreateUnknown
	}
	if err != nil {
		return Workspace{}, fmt.Errorf("%w: %w", ErrCreateUnknown, err)
	}
	return s.bindCreate(ctx, record, runtime)
}

func (s *Service) bindCreate(ctx context.Context, record Record, runtime Runtime) (Workspace, error) {
	expiry, err := s.store.Bind(ctx, record.ID, runtime)
	if err != nil {
		return Workspace{}, fmt.Errorf("%w: %w", ErrCreateUnknown, err)
	}
	record.ExpiresAt = expiry
	return record.workspace(runtime)
}

func (s *Service) Get(ctx context.Context, actor identity.Actor, id string) (Workspace, error) {
	record, err := s.lookup(ctx, actor, id)
	if err != nil {
		return Workspace{}, err
	}
	return s.get(ctx, record)
}

func (s *Service) get(ctx context.Context, record Record) (Workspace, error) {
	if !record.active(time.Now()) {
		return Workspace{}, ErrNotFound
	}
	runtime, err := s.provider.Get(ctx, record.ProviderID)
	if err != nil {
		return Workspace{}, err
	}
	return record.workspace(runtime)
}

func (s *Service) Delete(ctx context.Context, actor identity.Actor, id string) error {
	record, err := s.lookup(ctx, actor, id)
	if err != nil {
		return err
	}
	if record.ProviderID == "" {
		return ErrNotFound
	}
	if record.Deleted {
		return nil
	}
	if err := s.provider.Delete(ctx, record.ProviderID); err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	// Record the provider's confirmed deletion even if the caller has gone away.
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return s.store.MarkDeleted(deleteCtx, id)
}

func (s *Service) Run(ctx context.Context, actor identity.Actor, id string, command Command) (RunResult, error) {
	record, err := s.commandTarget(ctx, actor, id, command)
	if err != nil {
		return RunResult{}, err
	}
	ctx, cancel := context.WithDeadline(ctx, record.ExpiresAt)
	defer cancel()
	if command.AttemptID != "" {
		return s.runAttempt(ctx, record, command, nil)
	}
	return s.provider.Run(ctx, record.ProviderID, command)
}

func (s *Service) commandTarget(ctx context.Context, actor identity.Actor, id string, command Command) (Record, error) {
	record, err := s.lookup(ctx, actor, id)
	if err != nil {
		return Record{}, err
	}
	if !record.active(time.Now()) {
		return Record{}, ErrNotFound
	}
	if err := validateCommand(command); err != nil {
		return Record{}, err
	}
	return record, nil
}

func (s *Service) lookup(ctx context.Context, actor identity.Actor, id string) (Record, error) {
	if err := authorize(actor); err != nil {
		return Record{}, err
	}
	return s.store.FindWorkspace(ctx, actor, id)
}

func (r Record) active(now time.Time) bool {
	return r.ProviderID != "" && !r.Deleted && now.Before(r.ExpiresAt)
}

func (r Record) workspace(runtime Runtime) (Workspace, error) {
	expiry := r.ExpiresAt
	if runtime.ExpiresAt.Before(expiry) {
		expiry = runtime.ExpiresAt
	}
	if !time.Now().Before(expiry) {
		return Workspace{}, ErrNotFound
	}
	return Workspace{ID: r.ID, Image: r.Image, State: runtime.State, ExpiresAt: expiry}, nil
}

func authorize(actor identity.Actor) error {
	if actor.Kind != identity.User || actor.SubjectID == "" {
		return ErrUnauthorized
	}
	if !identity.ValidNamespace(actor.Namespace) {
		return fmt.Errorf("%w: invalid namespace", ErrInvalidArgument)
	}
	return nil
}

func validateCommand(command Command) error {
	if len(command.Argv) == 0 || command.Argv[0] == "" {
		return fmt.Errorf("%w: argv must start with an executable", ErrInvalidArgument)
	}
	for _, arg := range command.Argv {
		if !safeText(arg) {
			return fmt.Errorf("%w: each argument must be valid UTF-8 without NUL", ErrInvalidArgument)
		}
	}
	for name, value := range command.Env {
		if !validEnvName(name) || !safeText(value) {
			return fmt.Errorf("%w: invalid environment name or value", ErrInvalidArgument)
		}
	}
	return nil
}

func safeText(s string) bool {
	return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

func validEnvName(name string) bool {
	if name == "" {
		return false
	}
	for i := range len(name) {
		b := name[i]
		switch {
		case b == '_', b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', i > 0 && b >= '0' && b <= '9':
		default:
			return false
		}
	}
	return true
}
