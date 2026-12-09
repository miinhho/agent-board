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
	"net/url"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/robfig/cron/v3"
	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

type sqlStore struct {
	queries
	db  *sql.DB
	now func() time.Time // SQLite clock, or an explicit override in store tests.
}

// Open opens the configured SQLite file without starting consumers.
func Open(ctx context.Context, config Config) (*Service, error) {
	s, err := newService(config)
	if err != nil {
		return nil, err
	}
	s.store, err = OpenSQLiteStore(ctx, config.Path)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// OpenSQLiteStore opens or migrates a file without starting consumers.
func OpenSQLiteStore(ctx context.Context, path string) (Store, error) {
	if path == "" || path == ":memory:" {
		return nil, ErrInvalid
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	uri := (&url.URL{Path: filepath.ToSlash(path)}).EscapedPath()
	db, err := sql.Open("sqlite", "file:"+uri+"?_pragma=busy_timeout(1000)&_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	s := &sqlStore{queries: queries{conn: db}, db: db, now: time.Now}
	db.SetMaxOpenConns(1)
	if err := s.write(ctx, func(tx queries) error {
		var legacy bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info('execution_runs') WHERE name = 'dispatch_until')`).Scan(&legacy); err != nil {
			return err
		}
		if legacy {
			// A queued Run is the durable dispatch, regardless of whether River
			// had acknowledged its handoff. Running Attempts retain their leases.
			if _, err := tx.ExecContext(ctx, `DROP INDEX IF EXISTS execution_runs_dispatch;
       DROP INDEX IF EXISTS execution_runs_ready;
       ALTER TABLE execution_runs DROP COLUMN dispatch_id;
       ALTER TABLE execution_runs DROP COLUMN dispatch_until;`); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		for _, column := range []struct{ table, name, definition string }{
			{"execution_runs", "trace_context", "TEXT NOT NULL DEFAULT ''"},
			{"execution_attempts", "command_tracked", "INTEGER NOT NULL DEFAULT 0"},
		} {
			var exists bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pragma_table_info(?) WHERE name = ?)`, column.table, column.name).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				if _, err := tx.ExecContext(ctx, "ALTER TABLE "+column.table+" ADD COLUMN "+column.name+" "+column.definition); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		return nil, errors.Join(fmt.Errorf("migrate execution: %w", err), db.Close())
	}
	return s, nil
}

func (s *sqlStore) Close() error { return s.db.Close() }

func (s *sqlStore) write(ctx context.Context, change func(queries) error) error {
	var opts *sql.TxOptions
	if s.driver != "" {
		opts = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := s.db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := change(queries{conn: tx, driver: s.driver}); err != nil {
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

// Sample on the primary, in the caller's transaction when applicable. In
// particular, PostgreSQL's CURRENT_TIMESTAMP would predate any lock wait.
func (s *sqlStore) currentTime(ctx context.Context, q queries) (time.Time, error) {
	if s.now != nil {
		return clockTime(s.now()), nil
	}
	stmt := `SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint`
	if q.driver == "mysql" {
		stmt = `SELECT TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6))`
	}
	var at int64
	if err := q.QueryRowContext(ctx, stmt).Scan(&at); err != nil {
		return time.Time{}, err
	}
	return instant(at), nil
}

type scanner interface{ Scan(...any) error }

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

// Lock only the authorized aggregate, never a different owner's task with the same supplied ID.
func (q queries) taskRow(ctx context.Context, actor identity.Principal, id, columns string, forUpdate bool) *sql.Row {
	stmt := "SELECT " + columns + " FROM execution_tasks WHERE id = ? AND tenant = ? AND owner = ?"
	if forUpdate {
		stmt += q.lock("", false)
	}
	return q.QueryRowContext(ctx, stmt, q.value(id), q.value(actor.TenantID), q.value(actor.SubjectID))
}

func ownerTask(ctx context.Context, db queries, actor identity.Principal, id string) (Task, error) {
	return scanTask(db.taskRow(ctx, actor, id, taskColumns, false))
}

func replayTask(ctx context.Context, db queries, key string, raw []byte, task Task) (Task, error) {
	var prior []byte
	var created int64
	err := db.QueryRowContext(ctx, `SELECT id, spec, created_at, initial_run_id FROM execution_tasks WHERE tenant = ? AND owner = ? AND request_key = ?`,
		db.value(task.Owner.TenantID), db.value(task.Owner.SubjectID), db.key(key)).Scan(&task.ID, &prior, &created, &task.InitialRunID)
	if err != nil {
		return Task{}, asNotFound(err)
	}
	if !bytes.Equal(prior, raw) {
		return Task{}, ErrConflict
	}
	task.CreatedAt = instant(created)
	return task, nil
}

func (s *sqlStore) ReplayTask(ctx context.Context, actor identity.Principal, key string, spec TaskSpec) (Task, error) {
	raw, err := json.Marshal(spec)
	if err != nil {
		return Task{}, err
	}
	return replayTask(ctx, s.queries, key, raw, Task{Owner: actor, Spec: spec})
}

func (s *sqlStore) CreateTask(ctx context.Context, actor identity.Principal, key string, spec TaskSpec, origin RunOrigin) (Task, error) {
	var err error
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
	err = s.write(ctx, func(tx queries) error {
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		task.ID, task.CreatedAt = rand.Text(), now
		var next int64
		if spec.Schedule.Kind == ScheduleRecurring {
			next = micros(spec.Schedule.At)
			if calendar != nil {
				next = micros(nextCalendarSlot(calendar, now, lastCalendarStart(spec.RunTimeout)))
			}
		}
		inserted, err := tx.insertUnique(ctx, `INSERT INTO execution_tasks (id, tenant, owner, request_key, spec, created_at, subscription, next_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			tx.value(task.ID), tx.value(actor.TenantID), tx.value(actor.SubjectID), tx.key(key), raw, micros(now), tx.value(spec.SignalSubscriptionID), next)
		if err != nil {
			return err
		}
		if !inserted {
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
		run, err = s.createRun(ctx, tx, task, "initial", "", nil, now, due, origin)
		if err != nil {
			return err
		}
		task.InitialRunID = run.ID
		_, err = tx.ExecContext(ctx, `UPDATE execution_tasks SET initial_run_id = ? WHERE id = ?`, tx.value(run.ID), tx.value(task.ID))
		return err
	})
	if err != nil {
		return Task{}, err
	}
	return task, nil
}

func (s *sqlStore) GetTask(ctx context.Context, actor identity.Principal, id string) (Task, error) {
	return ownerTask(ctx, s.queries, actor, id)
}

const runView = `SELECT r.id, r.task_id, t.tenant, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r."signal", r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id`

type storedRun struct {
	Run
	attemptEnds  time.Time
	traceContext string
}

func scanRun(row scanner) (storedRun, error) {
	var r storedRun
	var created, ready, deadline, finished, attemptEnds int64
	err := row.Scan(&r.ID, &r.TaskID, &r.Owner.TenantID, &r.Owner.SubjectID, &r.Status, &created, &ready, &deadline, &finished,
		&r.ActiveAttemptID, &r.AttemptCount, &r.Failures, &r.WaitKey, &r.Input, &r.Checkpoint, &r.Signal, &r.ExitCode, &r.Error, &attemptEnds, &r.traceContext, &r.CommandStop)
	if err != nil {
		return storedRun{}, asNotFound(err)
	}
	r.Owner.Kind = identity.User
	r.CreatedAt, r.ReadyAt, r.Deadline, r.FinishedAt, r.attemptEnds = instant(created), instant(ready), instant(deadline), instant(finished), instant(attemptEnds)
	return r, nil
}

// Read the full view after acquiring the row: a concurrent cancellation may also
// have inserted a stop record, which a pre-lock join snapshot would miss.
func lockedRun(ctx context.Context, tx queries, actor identity.Principal, id string) (storedRun, error) {
	if tx.driver != "" {
		var locked string
		if err := tx.QueryRowContext(ctx, `SELECT r.id FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
			WHERE r.id = ? AND t.tenant = ? AND t.owner = ? FOR UPDATE OF r`, tx.value(id), tx.value(actor.TenantID), tx.value(actor.SubjectID)).Scan(&locked); err != nil {
			return storedRun{}, asNotFound(err)
		}
	}
	return ownerRun(ctx, tx, actor, id)
}

func ownerRun(ctx context.Context, db queries, actor identity.Principal, id string) (storedRun, error) {
	return scanRun(db.QueryRowContext(ctx, runView+` WHERE r.id = ? AND t.tenant = ? AND t.owner = ?`, db.value(id), db.value(actor.TenantID), db.value(actor.SubjectID)))
}

func (s *sqlStore) GetRun(ctx context.Context, actor identity.Principal, id string) (Run, error) {
	run, err := ownerRun(ctx, s.queries, actor, id)
	return run.Run, err
}

func (s *sqlStore) GetRunPayload(ctx context.Context, actor identity.Principal, id string, field RunPayload) ([]byte, error) {
	switch field {
	case InputPayload, CheckpointPayload, SignalPayload:
	default:
		return nil, ErrInvalid
	}
	var data []byte
	err := s.QueryRowContext(ctx, `SELECT r."`+string(field)+`"
		FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
		WHERE r.id = ? AND t.tenant = ? AND t.owner = ?`, s.value(id), s.value(actor.TenantID), s.value(actor.SubjectID)).Scan(&data)
	return data, asNotFound(err)
}

func (q queries) checkTaskOwner(ctx context.Context, actor identity.Principal, id string, forUpdate bool) error {
	var found int
	return asNotFound(q.taskRow(ctx, actor, id, "1", forUpdate).Scan(&found))
}

func (s *sqlStore) ListRunIDs(ctx context.Context, actor identity.Principal, taskID, after string, pageSize int) ([]string, string, error) {
	if err := s.checkTaskOwner(ctx, actor, taskID, false); err != nil {
		return nil, "", err
	}
	var position int64
	if after != "" {
		err := s.QueryRowContext(ctx, `SELECT rowid FROM execution_runs WHERE task_id = ? AND id = ?`, s.value(taskID), s.value(after)).Scan(&position)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", ErrInvalid
		}
		if err != nil {
			return nil, "", err
		}
	}
	rows, err := s.QueryContext(ctx, `SELECT id FROM execution_runs WHERE task_id = ? AND rowid > ? ORDER BY rowid LIMIT ?`, s.value(taskID), position, pageSize+1)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		if len(ids) == pageSize {
			return ids, ids[len(ids)-1], nil
		}
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, "", err
		}
		ids = append(ids, id)
	}
	return ids, "", rows.Err()
}

func (s *sqlStore) ListRuns(ctx context.Context, actor identity.Principal, taskID string) ([]Run, error) {
	if err := s.checkTaskOwner(ctx, actor, taskID, false); err != nil {
		return nil, err
	}
	rows, err := s.QueryContext(ctx, runView+` WHERE r.task_id = ? ORDER BY r.created_at, r.id`, s.value(taskID))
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
func (s *sqlStore) StartRun(ctx context.Context, actor identity.Principal, taskID, key string, input []byte, origin RunOrigin) (Run, error) {
	var run Run
	err := s.write(ctx, func(tx queries) error {
		task, err := scanTask(tx.taskRow(ctx, actor, taskID, taskColumns, true))
		if err != nil {
			return err
		}
		prior, err := scanRun(tx.QueryRowContext(ctx, runView+` WHERE r.task_id = ? AND r."trigger" = 'manual' AND r.trigger_key = ?`, tx.value(taskID), tx.key(key)))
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
		now, err := s.currentTime(ctx, tx)
		if err != nil {
			return err
		}
		run, err = s.createRun(ctx, tx, task, "manual", key, input, now, now, origin)
		return err
	})
	if err != nil {
		return Run{}, err
	}
	return run, nil
}

func (s *sqlStore) createRun(ctx context.Context, tx queries, task Task, trigger, key string, input []byte, now, due time.Time, origin RunOrigin) (Run, error) {
	run := Run{ID: rand.Text(), TaskID: task.ID, Owner: task.Owner, Status: RunQueued, CreatedAt: now, ReadyAt: due,
		Deadline: clockTime(due.Add(task.Spec.RunTimeout)), Input: input}
	if !now.Before(run.Deadline) {
		run.Status, run.FinishedAt, run.Error = RunDeadlineExceeded, now, "run deadline exceeded"
	}
	var traceContext string
	if origin != nil {
		traceContext = origin(run.ID, trigger)
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO execution_runs (id, task_id, "trigger", trigger_key, status, created_at, ready_at, deadline, input, finished_at, error, trace_context) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		tx.value(run.ID), tx.value(run.TaskID), trigger, tx.key(key), run.Status, micros(now), micros(due), micros(run.Deadline), input, micros(run.FinishedAt), run.Error, traceContext)
	if err != nil {
		return Run{}, err
	}
	return run, nil
}

func scanAttempt(row scanner) (Attempt, error) {
	var a Attempt
	var started, deadline, finished int64
	err := row.Scan(&a.ID, &a.RunID, &a.Number, &a.Status, &started, &deadline, &finished, &a.ExitCode, &a.Error)
	a.StartedAt, a.Deadline, a.FinishedAt = instant(started), instant(deadline), instant(finished)
	return a, err
}

func (s *sqlStore) ListAttempts(ctx context.Context, actor identity.Principal, runID string) ([]Attempt, error) {
	var found int
	err := s.QueryRowContext(ctx, `SELECT 1 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.tenant = ? AND t.owner = ?`, s.value(runID), s.value(actor.TenantID), s.value(actor.SubjectID)).Scan(&found)
	if err != nil {
		return nil, asNotFound(err)
	}
	rows, err := s.QueryContext(ctx, `SELECT id, run_id, number, status, started_at, deadline, finished_at, exit_code, error FROM execution_attempts WHERE run_id = ? ORDER BY number`, s.value(runID))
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
