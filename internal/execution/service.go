package execution

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// Store commits each mutation together with its dispatch eligibility. A queued
// Run is claimable only at its ready time and before its deadline. Claim must
// reserve capacity and create the fenced Attempt in the same transaction.
// Committing a signal also deduplicates its message before the caller ACKs it.
// Resource operations scope reads and writes to the supplied owner.
type Store interface {
	CreateTask(ctx context.Context, actor identity.Actor, key string, spec TaskSpec, origin RunOrigin) (Task, error)
	// ReplayTask returns only an exact historical reservation; it never creates one.
	ReplayTask(ctx context.Context, actor identity.Actor, key string, spec TaskSpec) (Task, error)
	GetTask(ctx context.Context, actor identity.Actor, id string) (Task, error)
	ListTasks(ctx context.Context, actor identity.Actor, workspaceID, afterID string, size int) ([]TaskListItem, string, error)
	SearchTasks(ctx context.Context, actor identity.Actor, workspaceID, executableQuery, afterID string, size int) ([]TaskListItem, string, error)
	GetRun(ctx context.Context, actor identity.Actor, id string) (Run, error)
	GetRunSummary(ctx context.Context, actor identity.Actor, id string) (RunSummary, error)
	ListRunSummaries(ctx context.Context, actor identity.Actor, taskID, afterID string, size int) ([]RunSummary, []TaskListItem, string, error)
	GetRunPayload(ctx context.Context, actor identity.Actor, id string, field RunPayload) ([]byte, error)
	ListRunIDs(ctx context.Context, actor identity.Actor, taskID, after string, pageSize int) ([]string, string, error)
	ListRuns(ctx context.Context, actor identity.Actor, taskID string) ([]Run, error)
	StartRun(ctx context.Context, actor identity.Actor, taskID, key string, input []byte, origin RunOrigin) (Run, error)
	ListAttempts(ctx context.Context, actor identity.Actor, runID string) ([]Attempt, error)
	CheckpointAttempt(ctx context.Context, actor identity.Actor, runID, attemptID string, payload []byte) error
	PrepareWait(ctx context.Context, actor identity.Actor, runID, attemptID, key string) error
	ParkAttempt(ctx context.Context, actor identity.Actor, runID, attemptID, key string) (RunTrace, error)
	// CancelRun fences the Run and persists its stop target before returning
	// the pending attempt ID. Replaying it returns that same target.
	CancelRun(ctx context.Context, actor identity.Actor, id string) (run Run, stopAttemptID string, err error)
	ClaimCommandStop(ctx context.Context, runID, attemptID string) (CommandStopClaim, error)
	NextCommandStop(ctx context.Context) (due, sampled time.Time, err error)
	SettleCommandStop(ctx context.Context, claim CommandStopClaim, confirmed bool) error
	CommitSignal(context.Context, Task, string, Signal, RunOrigin) (SignalCommit, error)
	InboxBindings(context.Context) ([]InboxBinding, error)
	ScheduleOccurrences(ctx context.Context, origin RunOrigin, after time.Time) error
	Reconcile(ctx context.Context, after time.Time) error
	Claim(ctx context.Context, capacity int, commandTracked bool, after time.Time) (ClaimedAttempt, error)
	CompleteAttempt(context.Context, AttemptInput, Outcome, error) (RunTrace, error)
	ActiveAttempts(ctx context.Context, attemptIDs []string) (map[string]struct{}, error)
	DiscoverDispatch(ctx context.Context, capacity int, canClaim bool, backoff WakeBackoff) (DispatchWake, error)
	Close() error
}

type Service struct {
	store            Store
	managedInbox     ManagedInboxStore
	stopClaim        func(context.Context, CommandStopClaim) (bool, error)
	config           Config
	wake             chan struct{}
	stopWake         chan struct{}
	inboxBindingWake chan struct{}
	lifecycle        sync.Mutex
	stop             context.CancelFunc
	done             chan struct{}
}

// NewService binds the consumers to a store. Close it after Stop succeeds.
func NewService(store Store, config Config) (*Service, error) {
	if store == nil || config.ManagedInboxFor != nil {
		return nil, ErrInvalid
	}
	s, err := newService(config, false)
	if err != nil {
		return nil, err
	}
	s.store = store
	return s, nil
}

func newService(config Config, installed bool) (*Service, error) {
	hasInbox := config.InboxFor != nil || config.ManagedInboxFor != nil
	if config.Runner == nil || config.MaxConcurrent < 0 || config.PollInterval < 0 ||
		hasInbox != (config.DecodeSignal != nil) || (config.InboxFor != nil && config.ManagedInboxFor != nil) {
		return nil, ErrInvalid
	}
	if config.MaxConcurrent == 0 {
		config.MaxConcurrent = 4
	}
	if config.PollInterval == 0 {
		config.PollInterval = 100 * time.Millisecond
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	service := &Service{config: config, wake: make(chan struct{}, 1)}
	if installed && config.ExclusiveDispatch && hasInbox {
		service.inboxBindingWake = make(chan struct{}, 1)
	}
	if installed {
		stopper, ok := config.Runner.(CommandClaimStopper)
		if !ok {
			return nil, ErrInvalid
		}
		service.stopClaim = stopper.StopClaim
	} else if stopper, ok := config.Runner.(ProgramStopper); ok {
		service.stopClaim = func(ctx context.Context, claim CommandStopClaim) (bool, error) {
			return stopper.StopAttempt(ctx, claim.Owner, claim.WorkspaceID, claim.AttemptID)
		}
	}
	if service.stopClaim != nil {
		service.stopWake = make(chan struct{}, 1)
	}
	return service, nil
}

func (s *Service) Close() error { return s.store.Close() }

func verifiedUser(actor identity.Actor) bool {
	return actor.Kind == identity.User && actor.Namespace != "" && actor.SubjectID != ""
}

func normalizeSpec(spec TaskSpec) (TaskSpec, error) {
	if spec.WorkspaceID == "" || len(spec.Argv) == 0 || spec.Argv[0] == "" || spec.RunTimeout < 0 || spec.AttemptTimeout < 0 || spec.RetryDelay < 0 || spec.MaxFailures < 0 {
		return TaskSpec{}, ErrInvalid
	}
	for _, arg := range spec.Argv {
		if !utf8.ValidString(arg) || strings.IndexByte(arg, 0) >= 0 {
			return TaskSpec{}, ErrInvalid
		}
	}
	if spec.RunTimeout == 0 {
		spec.RunTimeout = time.Hour
	}
	if spec.AttemptTimeout == 0 {
		spec.AttemptTimeout = min(spec.RunTimeout, 5*time.Minute)
	}
	if spec.MaxFailures == 0 {
		spec.MaxFailures = 3
	}
	if spec.RunTimeout < time.Microsecond || spec.AttemptTimeout < time.Microsecond {
		return TaskSpec{}, ErrInvalid
	}
	if spec.SignalSubscriptionID == "" {
		if spec.SignalPublisher != (identity.Principal{}) {
			return TaskSpec{}, ErrInvalid
		}
	} else if !spec.SignalPublisher.Valid() {
		return TaskSpec{}, ErrInvalid
	}
	if spec.Schedule.Kind == "" {
		spec.Schedule.Kind = ScheduleManual
	}
	spec.Schedule.At = ClockTime(spec.Schedule.At)
	if spec.Schedule.Cron != "" {
		if spec.Schedule.Kind != ScheduleRecurring || !spec.Schedule.At.IsZero() || spec.Schedule.Every != 0 {
			return TaskSpec{}, ErrInvalid
		}
		fields := strings.Fields(spec.Schedule.Cron)
		if len(fields) != 5 {
			return TaskSpec{}, ErrInvalid
		}
		spec.Schedule.Cron = strings.Join(fields, " ")
		return spec, nil
	}
	switch spec.Schedule.Kind {
	case ScheduleOnce, ScheduleRecurring:
		at := spec.Schedule.At
		if at.IsZero() || at.UnixMicro() == 0 || at.Year() < 1 || at.Year() > 9999 {
			return TaskSpec{}, ErrInvalid
		}
		if spec.Schedule.Kind == ScheduleRecurring && spec.Schedule.Every < time.Microsecond {
			return TaskSpec{}, ErrInvalid
		}
	case ScheduleManual, ScheduleImmediate, ScheduleEvent:
		if !spec.Schedule.At.IsZero() || (spec.Schedule.Kind == ScheduleEvent && spec.SignalSubscriptionID == "") {
			return TaskSpec{}, ErrInvalid
		}
	default:
		return TaskSpec{}, ErrInvalid
	}
	if spec.Schedule.Kind != ScheduleRecurring && spec.Schedule.Every != 0 {
		return TaskSpec{}, ErrInvalid
	}
	return spec, nil
}

func (s *Service) CreateTask(ctx context.Context, actor identity.Actor, key string, spec TaskSpec) (Task, error) {
	if !verifiedUser(actor) {
		return Task{}, ErrUnauthorized
	}
	spec, err := normalizeSpec(spec)
	if err != nil || key == "" {
		return Task{}, ErrInvalid
	}
	if spec.Schedule.Every%time.Microsecond != 0 || spec.Schedule.At.Add(spec.RunTimeout).Year() > 9999 {
		task, err := s.store.ReplayTask(ctx, actor, key, spec)
		if errors.Is(err, ErrNotFound) {
			return Task{}, ErrInvalid
		}
		return task, err
	}
	var origins runOrigins
	out, err := s.store.CreateTask(ctx, actor, key, spec, s.captureOrigins(ctx, &origins))
	if err == nil && (spec.Schedule.Kind == ScheduleRecurring || out.InitialRunID != "") {
		s.nudge()
	}
	origins.finish(err)
	return out, err
}

func (s *Service) GetTask(ctx context.Context, actor identity.Actor, id string) (Task, error) {
	if !verifiedUser(actor) {
		return Task{}, ErrUnauthorized
	}
	return s.store.GetTask(ctx, actor, id)
}

func (s *Service) GetRun(ctx context.Context, actor identity.Actor, id string) (Run, error) {
	if !verifiedUser(actor) {
		return Run{}, ErrUnauthorized
	}
	return s.store.GetRun(ctx, actor, id)
}

// RunPayload identifies a byte field without materializing the rest of a Run.
type RunPayload string

const (
	InputPayload      RunPayload = "input"
	CheckpointPayload RunPayload = "checkpoint"
	SignalPayload     RunPayload = "signal"
)

func (s *Service) GetRunPayload(ctx context.Context, actor identity.Actor, id string, field RunPayload) ([]byte, error) {
	if !verifiedUser(actor) {
		return nil, ErrUnauthorized
	}
	return s.store.GetRunPayload(ctx, actor, id, field)
}

func (s *Service) ListRunIDs(ctx context.Context, actor identity.Actor, taskID, after string, pageSize int) ([]string, string, error) {
	if !verifiedUser(actor) {
		return nil, "", ErrUnauthorized
	}
	if pageSize == 0 {
		pageSize = 100
	}
	if pageSize < 1 || pageSize > 1000 {
		return nil, "", ErrInvalid
	}
	return s.store.ListRunIDs(ctx, actor, taskID, after, pageSize)
}

func (s *Service) ListRuns(ctx context.Context, actor identity.Actor, taskID string) ([]Run, error) {
	if !verifiedUser(actor) {
		return nil, ErrUnauthorized
	}
	return s.store.ListRuns(ctx, actor, taskID)
}

func (s *Service) StartRun(ctx context.Context, actor identity.Actor, taskID, key string, input []byte) (Run, error) {
	if !verifiedUser(actor) {
		return Run{}, ErrUnauthorized
	}
	if key == "" {
		return Run{}, ErrInvalid
	}
	var origins runOrigins
	out, err := s.store.StartRun(ctx, actor, taskID, key, input, s.captureOrigins(ctx, &origins))
	if err == nil {
		s.nudge()
	}
	origins.finish(err)
	return out, err
}

func (s *Service) ListAttempts(ctx context.Context, actor identity.Actor, runID string) ([]Attempt, error) {
	if !verifiedUser(actor) {
		return nil, ErrUnauthorized
	}
	return s.store.ListAttempts(ctx, actor, runID)
}

func (s *Service) CheckpointAttempt(ctx context.Context, actor identity.Actor, runID, attemptID string, payload []byte) error {
	if !verifiedUser(actor) {
		return ErrUnauthorized
	}
	return s.store.CheckpointAttempt(ctx, actor, runID, attemptID, payload)
}

func (s *Service) PrepareWait(ctx context.Context, actor identity.Actor, runID, attemptID, key string) error {
	if !verifiedUser(actor) {
		return ErrUnauthorized
	}
	if key == "" {
		return ErrInvalid
	}
	return s.store.PrepareWait(ctx, actor, runID, attemptID, key)
}

func (s *Service) ParkAttempt(ctx context.Context, actor identity.Actor, runID, attemptID, key string) error {
	if !verifiedUser(actor) {
		return ErrUnauthorized
	}
	if key == "" {
		return ErrInvalid
	}
	park, err := s.store.ParkAttempt(ctx, actor, runID, attemptID, key)
	if err == nil {
		s.nudge()
		s.observeRunTransition("execution.run.park", park)
	}
	return err
}

func (s *Service) CancelRun(ctx context.Context, actor identity.Actor, id string) (Run, error) {
	if !verifiedUser(actor) {
		return Run{}, ErrUnauthorized
	}
	run, attemptID, err := s.store.CancelRun(ctx, actor, id)
	if err != nil {
		return Run{}, err
	}
	s.nudge()
	if attemptID == "" || s.stopClaim == nil {
		return run, nil
	}
	stopCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandStopTimeout+2*time.Second)
	defer cancel()
	claim, err := s.store.ClaimCommandStop(stopCtx, run.ID, attemptID)
	// Discovery must see the persisted lease even if the foreground stop stalls.
	s.nudgeCommandStop()
	if err != nil {
		return Run{}, err
	}
	if claim.RunID == "" {
		return run, nil
	}
	confirmed, err := s.performCommandStop(stopCtx, claim)
	if err != nil && !errors.Is(err, ErrStaleCommandStop) {
		return Run{}, err
	}
	if confirmed {
		run.CommandStop = "confirmed"
	}
	return run, nil
}
