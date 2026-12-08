package execution

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riversqlite"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/robfig/cron/v3"
	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

const dispatchQueue = "execution_dispatch"

type Service struct {
	db     *sql.DB
	queue  *river.Client[*sql.Tx]
	config Config
	now    func() time.Time
	wake   chan struct{}

	lifecycle sync.Mutex
	stop      context.CancelFunc
	done      chan struct{}
}

// Open migrates the SQLite file without starting consumers.
func Open(ctx context.Context, config Config) (*Service, error) {
	if config.Path == "" || config.Path == ":memory:" || config.Runner == nil || config.MaxConcurrent < 0 || config.PollInterval < 0 || config.DispatchTimeout < 0 || (config.InboxFor == nil) != (config.DecodeSignal == nil) {
		return nil, ErrInvalid
	}
	if config.MaxConcurrent == 0 {
		config.MaxConcurrent = 4
	}
	if config.PollInterval == 0 {
		config.PollInterval = 100 * time.Millisecond
	}
	if config.DispatchTimeout == 0 {
		config.DispatchTimeout = 30 * time.Second
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	path, err := filepath.Abs(config.Path)
	if err != nil {
		return nil, err
	}
	uri := (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath()
	db, err := sql.Open("sqlite", "file:"+uri+"?_pragma=busy_timeout(1000)&_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	s := &Service{db: db, config: config, now: time.Now, wake: make(chan struct{}, 1)}
	db.SetMaxOpenConns(1)
	if err := s.initialize(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return s, nil
}

func (s *Service) initialize(ctx context.Context) error {
	if err := s.write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		var hasTraceContext bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('execution_runs') WHERE name = 'trace_context')`).Scan(&hasTraceContext); err != nil {
			return err
		}
		if hasTraceContext {
			return nil
		}
		_, err := tx.ExecContext(ctx, `ALTER TABLE execution_runs ADD COLUMN trace_context TEXT NOT NULL DEFAULT ''`)
		return err
	}); err != nil {
		return fmt.Errorf("migrate execution: %w", err)
	}
	driver := riversqlite.New(s.db)
	migrator, err := rivermigrate.New(driver, nil)
	if err != nil {
		return err
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return fmt.Errorf("migrate execution dispatch: %w", err)
	}
	workers := river.NewWorkers()
	river.AddWorker(workers, &dispatchWorker{service: s})
	s.queue, err = river.NewClient(driver, &river.Config{
		Queues:            map[string]river.QueueConfig{dispatchQueue: {MaxWorkers: 1}},
		Workers:           workers,
		PollOnly:          true,
		FetchPollInterval: 100 * time.Millisecond,
		Logger:            s.config.Logger,
	})
	return err
}

// Close releases the SQLite store. Stop must have succeeded first if started.
func (s *Service) Close() error { return s.db.Close() }

func (s *Service) write(ctx context.Context, change func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := change(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func micros(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMicro()
}

func instant(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.UnixMicro(n).UTC()
}

func clockTime(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

func verifiedUser(actor identity.Principal) bool {
	return actor.Kind == identity.User && actor.TenantID != "" && actor.SubjectID != ""
}

func validPublisher(actor identity.Principal) bool {
	return actor.TenantID != "" && actor.SubjectID != "" && (actor.Kind == identity.User || actor.Kind == identity.Workload)
}

func normalizeSpec(actor identity.Principal, spec TaskSpec) (TaskSpec, error) {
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
	} else if !validPublisher(spec.SignalPublisher) || spec.SignalPublisher.TenantID != actor.TenantID {
		return TaskSpec{}, ErrInvalid
	}
	if spec.Schedule.Kind == "" {
		spec.Schedule.Kind = ScheduleManual
	}
	spec.Schedule.At = clockTime(spec.Schedule.At)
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

type scanner interface{ Scan(...any) error }

type queryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

const taskColumns = `id, tenant, owner, spec, created_at, initial_run_id`

func scanTask(row scanner) (Task, error) {
	var task Task
	var raw []byte
	var created int64
	if err := row.Scan(&task.ID, &task.Owner.TenantID, &task.Owner.SubjectID, &raw, &created, &task.InitialRunID); err != nil {
		return Task{}, asNotFound(err)
	}
	task.Owner.Kind = identity.User
	task.CreatedAt = instant(created)
	return task, json.Unmarshal(raw, &task.Spec)
}

func asNotFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func ownerTask(ctx context.Context, db queryer, actor identity.Principal, id string) (Task, error) {
	return scanTask(db.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM execution_tasks WHERE id = ? AND tenant = ? AND owner = ?`, id, actor.TenantID, actor.SubjectID))
}

func replayTask(ctx context.Context, db queryer, key string, raw []byte, task Task) (Task, error) {
	var prior []byte
	var created int64
	err := db.QueryRowContext(ctx, `SELECT id, spec, created_at, initial_run_id FROM execution_tasks WHERE tenant = ? AND owner = ? AND request_key = ?`,
		task.Owner.TenantID, task.Owner.SubjectID, key).Scan(&task.ID, &prior, &created, &task.InitialRunID)
	if err != nil {
		return Task{}, asNotFound(err)
	}
	if !bytes.Equal(prior, raw) {
		return Task{}, ErrConflict
	}
	task.CreatedAt = instant(created)
	return task, nil
}

func (s *Service) CreateTask(ctx context.Context, actor identity.Principal, key string, spec TaskSpec) (Task, error) {
	if !verifiedUser(actor) {
		return Task{}, ErrUnauthorized
	}
	spec, err := normalizeSpec(actor, spec)
	if err != nil || key == "" {
		return Task{}, ErrInvalid
	}
	var calendar cron.Schedule
	if spec.Schedule.Cron != "" {
		calendar, err = parseCalendar(spec.Schedule.Cron)
		if err != nil {
			return Task{}, err
		}
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return Task{}, err
	}
	task := Task{Owner: actor, Spec: spec}
	if spec.Schedule.Every%time.Microsecond != 0 || spec.Schedule.At.Add(spec.RunTimeout).Year() > 9999 {
		// Older versions admitted these schedules. Only replay a matching reservation.
		task, err := replayTask(ctx, s.db, key, raw, task)
		if errors.Is(err, ErrNotFound) {
			return Task{}, ErrInvalid
		}
		return task, err
	}
	var origin originSpan
	err = s.write(ctx, func(tx *sql.Tx) error {
		now := clockTime(s.now())
		task.ID, task.CreatedAt = rand.Text(), now
		var next int64
		if spec.Schedule.Kind == ScheduleRecurring {
			next = micros(spec.Schedule.At)
			if calendar != nil {
				next = micros(nextCalendarSlot(calendar, now, lastCalendarStart(spec.RunTimeout)))
			}
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO execution_tasks (id, tenant, owner, request_key, spec, created_at, subscription, next_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
			task.ID, actor.TenantID, actor.SubjectID, key, raw, micros(now), spec.SignalSubscriptionID, next)
		if err != nil {
			return err
		}
		inserted, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if inserted == 0 {
			task, err = replayTask(ctx, tx, key, raw, task)
			if errors.Is(err, ErrNotFound) {
				return ErrConflict
			}
			return err
		}
		if calendar != nil && next == 0 {
			return ErrInvalid
		}
		if spec.Schedule.Kind != ScheduleImmediate && spec.Schedule.Kind != ScheduleOnce {
			return nil
		}
		due := now
		if spec.Schedule.Kind == ScheduleOnce {
			due = spec.Schedule.At
		}
		var run Run
		run, origin, err = s.createRun(ctx, tx, task, "initial", "", nil, now, due)
		if err != nil {
			return err
		}
		task.InitialRunID = run.ID
		_, err = tx.ExecContext(ctx, `UPDATE execution_tasks SET initial_run_id = ? WHERE id = ?`, run.ID, task.ID)
		return err
	})
	origin.finish(err)
	if err != nil {
		return Task{}, err
	}
	if spec.Schedule.Kind == ScheduleRecurring {
		s.nudge()
	}
	return task, nil
}

func (s *Service) GetTask(ctx context.Context, actor identity.Principal, id string) (Task, error) {
	if !verifiedUser(actor) {
		return Task{}, ErrUnauthorized
	}
	return ownerTask(ctx, s.db, actor, id)
}

const runView = `SELECT r.id, r.task_id, t.tenant, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r.signal, r.exit_code, r.error, r.attempt_ends, r.trace_context
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id`

type storedRun struct {
	Run
	attemptEnds  time.Time
	traceContext string
}

func scanRun(row scanner) (storedRun, error) {
	var r storedRun
	var created, ready, deadline, finished, attemptEnds int64
	err := row.Scan(&r.ID, &r.TaskID, &r.Owner.TenantID, &r.Owner.SubjectID, &r.Status, &created, &ready, &deadline, &finished,
		&r.ActiveAttemptID, &r.AttemptCount, &r.Failures, &r.WaitKey, &r.Input, &r.Checkpoint, &r.Signal, &r.ExitCode, &r.Error, &attemptEnds, &r.traceContext)
	if err != nil {
		return storedRun{}, asNotFound(err)
	}
	r.Owner.Kind = identity.User
	r.CreatedAt, r.ReadyAt, r.Deadline, r.FinishedAt, r.attemptEnds = instant(created), instant(ready), instant(deadline), instant(finished), instant(attemptEnds)
	return r, nil
}

func ownerRun(ctx context.Context, db queryer, actor identity.Principal, id string) (storedRun, error) {
	return scanRun(db.QueryRowContext(ctx, runView+` WHERE r.id = ? AND t.tenant = ? AND t.owner = ?`, id, actor.TenantID, actor.SubjectID))
}

func (s *Service) GetRun(ctx context.Context, actor identity.Principal, id string) (Run, error) {
	if !verifiedUser(actor) {
		return Run{}, ErrUnauthorized
	}
	run, err := ownerRun(ctx, s.db, actor, id)
	return run.Run, err
}

func (s *Service) ListRuns(ctx context.Context, actor identity.Principal, taskID string) ([]Run, error) {
	if !verifiedUser(actor) {
		return nil, ErrUnauthorized
	}
	var found int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM execution_tasks WHERE id = ? AND tenant = ? AND owner = ?`, taskID, actor.TenantID, actor.SubjectID).Scan(&found)
	if err != nil {
		return nil, asNotFound(err)
	}
	rows, err := s.db.QueryContext(ctx, runView+` WHERE r.task_id = ? ORDER BY r.created_at, r.id`, taskID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var runs []Run
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, r.Run)
	}
	return runs, rows.Err()
}

// StartRun requests an immediate invocation independently of the task schedule.
func (s *Service) StartRun(ctx context.Context, actor identity.Principal, taskID, key string, input []byte) (Run, error) {
	if !verifiedUser(actor) {
		return Run{}, ErrUnauthorized
	}
	if key == "" {
		return Run{}, ErrInvalid
	}
	var run Run
	var origin originSpan
	err := s.write(ctx, func(tx *sql.Tx) error {
		task, err := ownerTask(ctx, tx, actor, taskID)
		if err != nil {
			return err
		}
		prior, err := scanRun(tx.QueryRowContext(ctx, runView+` WHERE r.task_id = ? AND r.trigger = 'manual' AND r.trigger_key = ?`, taskID, key))
		if err == nil {
			if !bytes.Equal(prior.Input, input) {
				return ErrConflict
			}
			run = prior.Run
			return nil
		}
		if !errors.Is(err, ErrNotFound) {
			return err
		}
		now := clockTime(s.now())
		run, origin, err = s.createRun(ctx, tx, task, "manual", key, input, now, now)
		return err
	})
	origin.finish(err)
	if err != nil {
		return Run{}, err
	}
	return run, nil
}

func (s *Service) createRun(ctx context.Context, tx *sql.Tx, task Task, trigger, key string, input []byte, now, due time.Time) (Run, originSpan, error) {
	run := Run{ID: rand.Text(), TaskID: task.ID, Owner: task.Owner, Status: RunQueued, CreatedAt: now, ReadyAt: due,
		Deadline: clockTime(due.Add(task.Spec.RunTimeout)), Input: input}
	if !now.Before(run.Deadline) {
		run.Status, run.FinishedAt, run.Error = RunDeadlineExceeded, now, "run deadline exceeded"
	}
	traceContext, origin := s.startRunOrigin(ctx, run.ID, trigger)
	_, err := tx.ExecContext(ctx, `INSERT INTO execution_runs (id, task_id, trigger, trigger_key, status, created_at, ready_at, deadline, input, finished_at, error, trace_context) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.ID, run.TaskID, trigger, key, run.Status, micros(now), micros(due), micros(run.Deadline), input, micros(run.FinishedAt), run.Error, traceContext)
	if err != nil {
		return Run{}, origin, err
	}
	if run.Status == RunQueued {
		err = s.enqueue(ctx, tx, run.ID, now, due)
	}
	return run, origin, err
}

func scanAttempt(row scanner) (Attempt, error) {
	var a Attempt
	var started, deadline, finished int64
	err := row.Scan(&a.ID, &a.RunID, &a.Number, &a.Status, &started, &deadline, &finished, &a.ExitCode, &a.Error)
	a.StartedAt, a.Deadline, a.FinishedAt = instant(started), instant(deadline), instant(finished)
	return a, err
}

func (s *Service) ListAttempts(ctx context.Context, actor identity.Principal, runID string) ([]Attempt, error) {
	if !verifiedUser(actor) {
		return nil, ErrUnauthorized
	}
	var found int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.tenant = ? AND t.owner = ?`, runID, actor.TenantID, actor.SubjectID).Scan(&found)
	if err != nil {
		return nil, asNotFound(err)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id, run_id, number, status, started_at, deadline, finished_at, exit_code, error FROM execution_attempts WHERE run_id = ? ORDER BY number`, runID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var attempts []Attempt
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		attempts = append(attempts, a)
	}
	return attempts, rows.Err()
}
