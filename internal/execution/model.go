package execution

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.opentelemetry.io/otel/trace"
)

var (
	ErrInvalid       = errors.New("invalid execution request")
	ErrUnauthorized  = errors.New("execution requires an authenticated user")
	ErrNotFound      = errors.New("execution resource not found")
	ErrConflict      = errors.New("execution key already used for a different request")
	ErrStaleAttempt  = errors.New("execution attempt is no longer active")
	ErrInvalidSignal = errors.New("invalid execution signal")
)

// MaxConcurrent limits active leases across services sharing the same database;
// those services must agree on it. Each Service also limits in-flight
// runner calls to twice MaxConcurrent, including revoked calls still unwinding.
// If that local limit is reached, queued Runs can expire while waiting.
// InboxFor must bind a consumer scoped to the task owner, not the whole namespace.
// DecodeSignal maps the Inbox payload to an event or wait correlation.
// Tracer processors and ObserveSignal must not block on export; application
// wiring uses bounded SDK batch processors. Observations are best effort.
type Config struct {
	Runner        ProgramRunner
	InboxFor      func(identity.Actor) Inbox
	DecodeSignal  func(Delivery) (Signal, error)
	MaxConcurrent int
	PollInterval  time.Duration
	Logger        *slog.Logger
	Tracer        trace.Tracer
	ObserveSignal func(ctx context.Context, runID, outcome string, linked bool)

	// ExclusiveDispatch disables idle dispatch probes and enables installed Inbox
	// binding snapshots. Set it only while holding the Execution SQLite writer
	// guard across the worker's entire lifetime.
	ExclusiveDispatch bool

	// ManagedInboxFor binds the exact durable consumer on a managed Task store.
	// It cannot be combined with the legacy owner-only InboxFor.
	ManagedInboxFor func(context.Context, InboxBinding, string) (ManagedInboxConsumer, error)
}

type ScheduleKind string

const (
	ScheduleManual    ScheduleKind = "manual"
	ScheduleImmediate ScheduleKind = "immediate"
	ScheduleOnce      ScheduleKind = "once"
	ScheduleRecurring ScheduleKind = "recurring"
	ScheduleEvent     ScheduleKind = "event"
)

// At anchors an interval cadence or specifies a one-shot start time.
type Schedule struct {
	Kind  ScheduleKind
	At    time.Time
	Every time.Duration
	Cron  string `json:",omitempty"`
}

// SignalPublisher identifies the expected Inbox-attested sender, not the consumer.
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
	Owner        identity.Actor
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
	Owner           identity.Actor
	Status          RunStatus
	CreatedAt       time.Time
	ReadyAt         time.Time
	Deadline        time.Time
	FinishedAt      time.Time
	ActiveAttemptID string
	CommandStop     string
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

type AttemptReason string

const (
	AttemptNonzeroExit          AttemptReason = "program exited unsuccessfully"
	AttemptRunnerError          AttemptReason = "runner error"
	AttemptInvalidWait          AttemptReason = "program requested an unprepared or invalid wait"
	AttemptLeaseExpired         AttemptReason = "attempt lease expired"
	AttemptRunDeadline          AttemptReason = "run deadline exceeded"
	AttemptRunCanceled          AttemptReason = "run canceled"
	AttemptAdmissionDenied      AttemptReason = "launch admission denied before submission"
	AttemptAdmissionUnavailable AttemptReason = "launch admission unavailable before submission"
)

type Attempt struct {
	ID                                 string
	RunID                              string
	Number                             int
	Status                             AttemptStatus
	StartedAt                          time.Time
	Deadline                           time.Time
	FinishedAt                         time.Time
	ExitCode                           *int
	Error                              string
	Reason                             AttemptReason
	RetriedAsAttempt, ResumedAsAttempt int
	RetryEligibleAt                    time.Time
}

type AttemptInput struct {
	Run            Run
	Attempt        Attempt
	Spec           TaskSpec
	WorkloadID     string // Installed Run's durable workload principal; empty for legacy Runs.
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
