package execution

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var (
	ErrInvalid       = errors.New("invalid execution request")
	ErrUnauthorized  = errors.New("execution requires an authenticated user")
	ErrNotFound      = errors.New("execution resource not found")
	ErrConflict      = errors.New("execution key already used for a different request")
	ErrStaleAttempt  = errors.New("execution attempt is no longer active")
	ErrInvalidSignal = errors.New("invalid execution signal")
)

// Services sharing one SQLite file must use the same MaxConcurrent. Expired
// attempts no longer count toward the limit even if their processes outlive them.
// InboxFor must bind a consumer scoped to the task owner, not the whole tenant.
// DecodeSignal maps the Inbox payload to an event or wait correlation.
type Config struct {
	Path            string
	Runner          ProgramRunner
	InboxFor        func(identity.Principal) Inbox
	DecodeSignal    func(Delivery) (Signal, error)
	MaxConcurrent   int
	PollInterval    time.Duration
	DispatchTimeout time.Duration
	Logger          *slog.Logger
}

type ScheduleKind string

const (
	ScheduleManual    ScheduleKind = "manual"
	ScheduleImmediate ScheduleKind = "immediate"
	ScheduleOnce      ScheduleKind = "once"
	ScheduleRecurring ScheduleKind = "recurring"
	ScheduleEvent     ScheduleKind = "event"
)

// For recurring tasks, At anchors the cadence and downtime coalesces into the
// latest due occurrence. For one-shot tasks, At is the intended start time.
type Schedule struct {
	Kind  ScheduleKind
	At    time.Time
	Every time.Duration
}

// TaskSpec is immutable. MaxFailures bounds dispatch loss and attempt failure
// together; a successful park/resume does not consume this budget.
// An owner can bind a given SignalSubscriptionID to only one task.
// SignalPublisher is the exact authenticated publisher allowed to use it.
type TaskSpec struct {
	WorkspaceID          string
	Argv                 []string
	Schedule             Schedule
	SignalSubscriptionID string
	SignalPublisher      identity.Principal
	RunTimeout           time.Duration
	AttemptTimeout       time.Duration
	RetryDelay           time.Duration
	MaxFailures          int
}

type Task struct {
	ID           string
	Owner        identity.Principal
	Spec         TaskSpec
	CreatedAt    time.Time
	InitialRunID string
}

type RunStatus string

const (
	RunQueued           RunStatus = "queued"
	RunRunning          RunStatus = "running"
	RunWaiting          RunStatus = "waiting"
	RunSucceeded        RunStatus = "succeeded"
	RunFailed           RunStatus = "failed"
	RunCanceled         RunStatus = "canceled"
	RunDeadlineExceeded RunStatus = "deadline_exceeded"
)

// Run describes a logical invocation that may use multiple attempts. WaitKey
// and Signal describe the current wait or latest wake. Input never changes.
type Run struct {
	ID              string
	TaskID          string
	Owner           identity.Principal
	Status          RunStatus
	CreatedAt       time.Time
	ReadyAt         time.Time
	Deadline        time.Time
	FinishedAt      time.Time
	ActiveAttemptID string
	AttemptCount    int
	Failures        int
	WaitKey         string
	Input           []byte
	Checkpoint      []byte
	Signal          []byte
	ExitCode        *int
	Error           string
}

type AttemptStatus string

const (
	AttemptRunning   AttemptStatus = "running"
	AttemptSucceeded AttemptStatus = "succeeded"
	AttemptFailed    AttemptStatus = "failed"
	AttemptCanceled  AttemptStatus = "canceled"
	AttemptExpired   AttemptStatus = "expired"
	AttemptWaiting   AttemptStatus = "waiting"
)

type Attempt struct {
	ID         string
	RunID      string
	Number     int
	Status     AttemptStatus
	StartedAt  time.Time
	Deadline   time.Time
	FinishedAt time.Time
	ExitCode   *int
	Error      string
}

// ProgramRunner invokes the program as input.Run.Owner. An integration must
// obtain separately verifiable, narrowly scoped delegation for remote calls;
// it must not treat its own workload identity as the owner or persist secrets.
// Cancellation requests termination but do not prove the program stopped.
type ProgramRunner interface {
	Run(context.Context, AttemptInput) (Outcome, error)
}

type AttemptInput struct {
	Run            Run
	Attempt        Attempt
	Spec           TaskSpec
	SaveCheckpoint func(context.Context, []byte) error
	PrepareWait    func(context.Context, string) error
}

// Outcome commits an optional checkpoint together with exit or park. A nil
// Checkpoint leaves the previous checkpoint unchanged. A nonnil Wait requests
// a park instead of exit and must have a zero ExitCode.
type Outcome struct {
	ExitCode   int
	Checkpoint []byte
	Wait       *WaitRequest
}

type WaitRequest struct{ Key string }

// Signal starts an event task when both identifiers are empty, or targets a
// Run's specific named wait when both are supplied. Payload may be empty.
type Signal struct {
	RunID   string
	WaitKey string
	Payload []byte
}
