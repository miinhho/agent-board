package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/execution/internal/storetest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/robfig/cron/v3"
)

type sqlStore struct {
	queries
	db        *sql.DB
	now       func() time.Time // SQLite clock, or an explicit override in store tests.
	installed bool
}

// OpenSQLiteStore opens or initializes the current Execution schema.
func OpenSQLiteStore(ctx context.Context, path string) (execution.Store, error) {
	if path == "" || path == ":memory:" {
		return nil, execution.ErrInvalid
	}
	db, err := schemainit.OpenSQLite(ctx, path, "execution", sqliteSchema)
	if err != nil {
		return nil, err
	}
	db, now, err := storetest.Configure(ctx, db, time.Now)
	if err != nil {
		return nil, err
	}
	store := &sqlStore{queries: queries{conn: db}, db: db, now: now}
	if err := ensureExecutionRuntimeSchema(ctx, store.queries); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return store, nil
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

// Sample on the primary, in the caller's transaction when applicable. In
// particular, PostgreSQL's CURRENT_TIMESTAMP would predate any lock wait.
func (s *sqlStore) currentTime(ctx context.Context, q queries) (time.Time, error) {
	if s.now != nil {
		return execution.ClockTime(s.now()), nil
	}
	at, err := q.serverClock(ctx)
	if err != nil {
		return time.Time{}, err
	}
	return instant(at), nil
}

type scanner interface{ Scan(...any) error }

func scanTask(row scanner) (execution.Task, error) {
	var task execution.Task
	var raw []byte
	var created int64
	if err := row.Scan(&task.ID, &task.Owner.Namespace, &task.Owner.SubjectID, &raw, &created, &task.InitialRunID); err != nil {
		return execution.Task{}, asNotFound(err)
	}
	task.Owner.Kind = identity.User
	task.CreatedAt = instant(created)
	return task, json.Unmarshal(raw, &task.Spec)
}

func asNotFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return execution.ErrNotFound
	}
	return err
}

// Lock only the authorized aggregate, never a different owner's task with the same supplied ID.
func ownerTask(ctx context.Context, q queries, actor identity.Actor, id string, forUpdate bool) (execution.Task, error) {
	statement := qOwnerTask
	if forUpdate {
		statement = qOwnerTaskForUpdate
	}
	return scanTask(q.one(ctx, statement, q.value(id), q.value(actor.Namespace), q.value(actor.SubjectID)))
}

func replayTask(ctx context.Context, db queries, key string, raw []byte, task execution.Task) (execution.Task, error) {
	var prior []byte
	var created int64
	err := db.one(ctx, qReplayTask,
		db.value(task.Owner.Namespace), db.value(task.Owner.SubjectID), db.key(key)).Scan(&task.ID, &prior, &created, &task.InitialRunID)
	if err != nil {
		return execution.Task{}, asNotFound(err)
	}
	if !bytes.Equal(prior, raw) {
		return execution.Task{}, execution.ErrConflict
	}
	task.CreatedAt = instant(created)
	return task, nil
}

func (s *sqlStore) ReplayTask(ctx context.Context, actor identity.Actor, key string, spec execution.TaskSpec) (execution.Task, error) {
	raw, err := json.Marshal(spec)
	if err != nil {
		return execution.Task{}, err
	}
	return replayTask(ctx, s.queries, key, raw, execution.Task{Owner: actor, Spec: spec})
}

type taskReservation struct {
	task     execution.Task
	key      string
	raw      []byte
	calendar cron.Schedule
	inserted bool
}

func prepareTaskReservation(actor identity.Actor, key string, spec execution.TaskSpec) (taskReservation, error) {
	var err error
	var calendar cron.Schedule
	if spec.Schedule.Cron != "" {
		calendar, err = execution.ParseCalendar(spec.Schedule.Cron)
		if err != nil {
			return taskReservation{}, err
		}
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return taskReservation{}, err
	}
	return taskReservation{task: execution.Task{Owner: actor, Spec: spec}, key: key, raw: raw, calendar: calendar}, nil
}

func (s *sqlStore) CreateTask(ctx context.Context, actor identity.Actor, key string, spec execution.TaskSpec, origin execution.RunOrigin) (execution.Task, error) {
	reservation, err := prepareTaskReservation(actor, key, spec)
	if err != nil {
		return execution.Task{}, err
	}
	err = s.write(ctx, func(tx queries) error {
		if s.installed {
			if err := tx.lockAssignmentNamespace(ctx, actor.Namespace); err != nil {
				return err
			}
		}
		return s.reserveTask(ctx, tx, &reservation, "", origin)
	})
	if err != nil {
		return execution.Task{}, err
	}
	return reservation.task, nil
}

func (s *sqlStore) reserveTask(ctx context.Context, tx queries, reservation *taskReservation, consumer string, origin execution.RunOrigin) error {
	now, err := s.currentTime(ctx, tx)
	if err != nil {
		return err
	}
	task := &reservation.task
	actor, spec := task.Owner, task.Spec
	task.ID, task.CreatedAt = rand.Text(), now
	var next int64
	if spec.Schedule.Kind == execution.ScheduleRecurring {
		next = micros(spec.Schedule.At)
		if reservation.calendar != nil {
			next = micros(execution.FirstCalendarSlot(reservation.calendar, now, spec.RunTimeout))
		}
	}
	inserted, err := tx.insertUnique(ctx, qInsertTask,
		tx.value(task.ID), tx.value(actor.Namespace), tx.value(actor.SubjectID), tx.key(reservation.key), reservation.raw, micros(now), tx.value(spec.SignalSubscriptionID), next)
	if err != nil {
		return err
	}
	if !inserted {
		*task, err = replayTask(ctx, tx, reservation.key, reservation.raw, *task)
		if errors.Is(err, execution.ErrNotFound) {
			return execution.ErrConflict
		}
		return err
	}
	reservation.inserted = true
	if reservation.calendar != nil && next == 0 {
		return execution.ErrInvalid
	}
	if consumer != "" && spec.SignalSubscriptionID != "" {
		if _, err := tx.exec(ctx, qInsertTaskInboxConsumer,
			tx.value(task.ID), tx.value(consumer)); err != nil {
			return err
		}
	}
	if spec.Schedule.Kind != execution.ScheduleImmediate && spec.Schedule.Kind != execution.ScheduleOnce {
		return nil
	}
	due := now
	if spec.Schedule.Kind == execution.ScheduleOnce {
		due = spec.Schedule.At
	}
	run, err := s.createRun(ctx, tx, *task, "initial", "", nil, now, due, origin)
	if err != nil {
		return err
	}
	task.InitialRunID = run.ID
	_, err = tx.exec(ctx, qSetTaskInitialRun, tx.value(run.ID), tx.value(task.ID))
	return err
}

func (s *sqlStore) GetTask(ctx context.Context, actor identity.Actor, id string) (execution.Task, error) {
	return ownerTask(ctx, s.queries, actor, id, false)
}

type storedRun struct {
	execution.Run
	attemptEnds  time.Time
	traceContext string
}

func scanRun(row scanner) (storedRun, error) {
	var r storedRun
	var created, ready, deadline, finished, attemptEnds int64
	err := row.Scan(&r.ID, &r.TaskID, &r.Owner.Namespace, &r.Owner.SubjectID, &r.Status, &created, &ready, &deadline, &finished,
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
func lockedRun(ctx context.Context, tx queries, actor identity.Actor, id string) (storedRun, error) {
	if tx.driver != "" {
		var locked string
		if err := tx.one(ctx, qLockRun, tx.value(id), tx.value(actor.Namespace), tx.value(actor.SubjectID)).Scan(&locked); err != nil {
			return storedRun{}, asNotFound(err)
		}
	}
	return ownerRun(ctx, tx, actor, id)
}

func ownerRun(ctx context.Context, db queries, actor identity.Actor, id string) (storedRun, error) {
	return scanRun(db.one(ctx, qOwnerRun, db.value(id), db.value(actor.Namespace), db.value(actor.SubjectID)))
}

func (s *sqlStore) GetRun(ctx context.Context, actor identity.Actor, id string) (execution.Run, error) {
	run, err := ownerRun(ctx, s.queries, actor, id)
	return run.Run, err
}

func (s *sqlStore) GetRunPayload(ctx context.Context, actor identity.Actor, id string, field execution.RunPayload) ([]byte, error) {
	var statement engineStatement
	switch field {
	case execution.InputPayload:
		statement = qRunInput
	case execution.CheckpointPayload:
		statement = qRunCheckpoint
	case execution.SignalPayload:
		statement = qRunSignal
	default:
		return nil, execution.ErrInvalid
	}
	var data []byte
	err := s.one(ctx, statement, s.value(id), s.value(actor.Namespace), s.value(actor.SubjectID)).Scan(&data)
	return data, asNotFound(err)
}

func (q queries) checkTaskOwner(ctx context.Context, actor identity.Actor, id string, forUpdate bool) error {
	statement := qCheckTaskOwner
	if forUpdate {
		statement = qLockTaskOwner
	}
	var found int
	return asNotFound(q.one(ctx, statement, q.value(id), q.value(actor.Namespace), q.value(actor.SubjectID)).Scan(&found))
}

func (s *sqlStore) ListRunIDs(ctx context.Context, actor identity.Actor, taskID, after string, pageSize int) ([]string, string, error) {
	if err := s.checkTaskOwner(ctx, actor, taskID, false); err != nil {
		return nil, "", err
	}
	var position int64
	if after != "" {
		err := s.one(ctx, qRunCursor, s.value(taskID), s.value(after)).Scan(&position)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", execution.ErrInvalid
		}
		if err != nil {
			return nil, "", err
		}
	}
	rows, err := s.many(ctx, qListRunIDs, s.value(taskID), position, pageSize+1)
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

func (s *sqlStore) ListRuns(ctx context.Context, actor identity.Actor, taskID string) ([]execution.Run, error) {
	if err := s.checkTaskOwner(ctx, actor, taskID, false); err != nil {
		return nil, err
	}
	rows, err := s.many(ctx, qTaskRuns, s.value(taskID))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var runs []execution.Run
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
func (s *sqlStore) StartRun(ctx context.Context, actor identity.Actor, taskID, key string, input []byte, origin execution.RunOrigin) (execution.Run, error) {
	var run execution.Run
	err := s.write(ctx, func(tx queries) error {
		if s.installed {
			if err := tx.lockAssignmentNamespace(ctx, actor.Namespace); err != nil {
				return err
			}
		}
		task, err := ownerTask(ctx, tx, actor, taskID, true)
		if err != nil {
			return err
		}
		prior, err := scanRun(tx.one(ctx, qReplayManualRun, tx.value(taskID), tx.key(key)))
		if err == nil {
			if !bytes.Equal(prior.Input, input) {
				return execution.ErrConflict
			}
			run = prior.Run
			return nil
		}
		if !errors.Is(err, execution.ErrNotFound) {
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
		return execution.Run{}, err
	}
	return run, nil
}

func (s *sqlStore) createRun(ctx context.Context, tx queries, task execution.Task, trigger, key string, input []byte, now, due time.Time, origin execution.RunOrigin) (execution.Run, error) {
	var workload string
	if s.installed {
		var err error
		workload, err = runWorkloadForTask(ctx, tx, task)
		if err != nil {
			return execution.Run{}, err
		}
	}
	run := execution.Run{ID: rand.Text(), TaskID: task.ID, Owner: task.Owner, Status: execution.RunQueued, CreatedAt: now, ReadyAt: due,
		Deadline: execution.ClockTime(due.Add(task.Spec.RunTimeout)), Input: input}
	if !now.Before(run.Deadline) {
		run.Status, run.FinishedAt, run.Error = execution.RunDeadlineExceeded, now, "run deadline exceeded"
	}
	var traceContext string
	if origin != nil {
		traceContext = origin(run.ID, trigger)
	}
	if err := tx.insertRun(ctx, run, trigger, key, traceContext); err != nil {
		return execution.Run{}, err
	}
	if s.installed {
		if err := tx.insertRunWorkload(ctx, run.ID, workload); err != nil {
			return execution.Run{}, err
		}
	}
	return run, nil
}

func (s *sqlStore) ListAttempts(ctx context.Context, actor identity.Actor, runID string) ([]execution.Attempt, error) {
	var rows *sql.Rows
	var err error
	if s.now != nil {
		rows, err = s.many(ctx, qListAttemptsAt, micros(execution.ClockTime(s.now())), s.value(runID), s.value(actor.Namespace), s.value(actor.SubjectID))
	} else {
		rows, err = s.many(ctx, qListAttempts, s.value(runID), s.value(actor.Namespace), s.value(actor.SubjectID))
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var attempts []execution.Attempt
	var runStatus execution.RunStatus
	var ready, deadline, readAt int64
	found := false
	for rows.Next() {
		found = true
		a := execution.Attempt{RunID: runID}
		var id, status, reason sql.NullString
		var number, started, attemptDeadline, finished sql.NullInt64
		if err := rows.Scan(&runStatus, &ready, &deadline, &readAt, &id, &number, &status,
			&started, &attemptDeadline, &finished, &a.ExitCode, &reason); err != nil {
			return nil, err
		}
		if !id.Valid {
			continue
		}
		a.ID, a.Number, a.Status, a.Error = id.String, int(number.Int64), execution.AttemptStatus(status.String), reason.String
		a.StartedAt, a.Deadline, a.FinishedAt = instant(started.Int64), instant(attemptDeadline.Int64), instant(finished.Int64)
		a.Reason = recordedAttemptReason(a.Status, a.Error)
		if len(attempts) > 0 {
			prev := &attempts[len(attempts)-1]
			if prev.Status == execution.AttemptWaiting {
				prev.ResumedAsAttempt = a.Number
			} else if retryableReason(prev.Reason) {
				prev.RetriedAsAttempt = a.Number
			}
		}
		attempts = append(attempts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !found {
		return nil, execution.ErrNotFound
	}
	if len(attempts) != 0 && runStatus == execution.RunQueued && ready != 0 && ready < deadline && readAt < deadline {
		last := &attempts[len(attempts)-1]
		if retryableReason(last.Reason) {
			last.RetryEligibleAt = instant(ready)
		}
	}
	return attempts, nil
}

func recordedAttemptReason(status execution.AttemptStatus, stored string) execution.AttemptReason {
	reason := execution.AttemptReason(stored)
	switch reason {
	case execution.AttemptNonzeroExit, execution.AttemptRunnerError, execution.AttemptInvalidWait:
		if status == execution.AttemptFailed {
			return reason
		}
	case execution.AttemptLeaseExpired, execution.AttemptRunDeadline:
		if status == execution.AttemptExpired {
			return reason
		}
	case execution.AttemptRunCanceled, execution.AttemptAdmissionDenied, execution.AttemptAdmissionUnavailable:
		if status == execution.AttemptCanceled {
			return reason
		}
	}
	return ""
}

func retryableReason(reason execution.AttemptReason) bool {
	return reason == execution.AttemptNonzeroExit || reason == execution.AttemptRunnerError || reason == execution.AttemptLeaseExpired
}
