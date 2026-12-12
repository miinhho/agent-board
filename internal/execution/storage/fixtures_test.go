package storage

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

var testOwner = identity.Actor{Namespace: "primary", Principal: identity.Principal{Kind: identity.User, SubjectID: "operator"}}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("error = %v; want %v", got, want)
	}
}

func spec() execution.TaskSpec {
	return execution.TaskSpec{WorkspaceID: "workspace", Argv: []string{"program", "argument"}, RunTimeout: time.Minute, AttemptTimeout: 10 * time.Second, MaxFailures: 3}
}

func signalSpec() execution.TaskSpec {
	s := spec()
	s.SignalSubscriptionID = "subscription"
	s.SignalPublisher = identity.Principal{Kind: identity.Workload, SubjectID: "publisher"}
	return s
}

type programFunc func(context.Context, execution.AttemptInput) (execution.Outcome, error)

func (f programFunc) Run(ctx context.Context, in execution.AttemptInput) (execution.Outcome, error) {
	return f(ctx, in)
}

type serviceFixture struct {
	*execution.Service
	store    execution.Store
	capacity int
	tracked  bool
}

func newServiceFixture(store execution.Store, cfg execution.Config) (*serviceFixture, error) {
	capacity := cfg.MaxConcurrent
	if capacity == 0 {
		capacity = 4
	}
	s, err := execution.NewService(store, cfg)
	if err != nil {
		return nil, err
	}
	return &serviceFixture{Service: s, store: store, capacity: capacity}, nil
}

func (s *serviceFixture) setTestClock(now func() time.Time) { s.store.(*sqlStore).now = now }
func (s *serviceFixture) acceptSignal(ctx context.Context, task execution.Task, delivery execution.Delivery, signal execution.Signal) (string, error) {
	receipt, err := s.store.CommitSignal(ctx, task, delivery.MessageID, signal, nil)
	return receipt.RunID, err
}

func event(task execution.Task, messageID string) execution.Delivery {
	return execution.Delivery{MessageID: messageID, Publisher: task.Spec.SignalPublisher}
}

func testOpen(t *testing.T, path string) *serviceFixture {
	t.Helper()
	if path == "" {
		path = filepath.Join(t.TempDir(), "execution.sqlite")
	}
	store, err := OpenSQLiteStore(t.Context(), path)
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	s, err := newServiceFixture(store, execution.Config{Runner: programFunc(func(context.Context, execution.AttemptInput) (execution.Outcome, error) {
		return execution.Outcome{}, nil
	})})
	check(t, err)
	return s
}

func fixedClock(s *serviceFixture) *time.Time {
	now := execution.ClockTime(time.Now())
	s.setTestClock(func() time.Time { return now })
	return &now
}

func claimRun(t *testing.T, s *serviceFixture, runID string) execution.AttemptInput {
	t.Helper()
	in, err := s.store.Claim(t.Context(), s.capacity, s.tracked, time.Time{})
	check(t, err)
	if in.Run.ID != runID || in.Attempt.ID == "" {
		t.Fatalf("claim = %+v; want Run %q", in, runID)
	}
	return in.AttemptInput
}

func makeTask(t *testing.T, s *serviceFixture, key string, spec execution.TaskSpec) execution.Task {
	t.Helper()
	task, err := s.CreateTask(t.Context(), testOwner, key, spec)
	check(t, err)
	return task
}

func makeRun(t *testing.T, s *serviceFixture, task execution.Task, key string, input []byte) execution.Run {
	t.Helper()
	run, err := s.StartRun(t.Context(), task.Owner, task.ID, key, input)
	check(t, err)
	return run
}

type installedTestRunner struct{}

func (installedTestRunner) Run(context.Context, execution.AttemptInput) (execution.Outcome, error) {
	return execution.Outcome{}, nil
}
func (installedTestRunner) StopClaim(context.Context, execution.CommandStopClaim) (bool, error) {
	return false, nil
}

func installedServices(t *testing.T, store *WorkloadAssignmentStore, cfg execution.Config, admit execution.WorkloadAssignmentAdmission) (*serviceFixture, *execution.WorkloadAssignmentService) {
	t.Helper()
	if cfg.Runner == nil {
		cfg.Runner = installedTestRunner{}
	}
	if admit == nil {
		admit = func(context.Context, string, string, string) error { return nil }
	}
	s, assignments, err := execution.NewManagedWorkloadAssignmentServices(store, cfg,
		func(_ context.Context, a identity.Actor) (bool, error) { return a == testOwner, nil }, admit)
	check(t, err)
	return &serviceFixture{Service: s, store: store, capacity: 4, tracked: true}, assignments
}

func setInstalledTestAssignment(t *testing.T, assignments *execution.WorkloadAssignmentService, key, workload string, revision execution.AssignmentRevision) {
	t.Helper()
	_, err := assignments.SetWorkloadAssignment(t.Context(), testOwner, execution.SetWorkloadAssignmentRequest{
		RequestID: key, OwnerID: testOwner.SubjectID, WorkloadID: workload, ExpectedRevision: &revision,
	})
	check(t, err)
}

// Catalog and fault injection deliberately query the real pool outside the adapter.
var serverStatements sync.Map

func (q queries) bind(statement string) string {
	if q.driver == "" {
		return statement
	}
	key := struct{ driver, sql string }{q.driver, statement}
	if bound, ok := serverStatements.Load(key); ok {
		return bound.(string)
	}
	var bound string
	if q.driver == "mysql" {
		bound = strings.ReplaceAll(statement, "\"", "`")
	} else {
		var b strings.Builder
		b.Grow(len(statement))
		i := 0
		for part := range strings.SplitSeq(statement, "?") {
			if i > 0 {
				b.WriteByte('$')
				b.WriteString(strconv.Itoa(i))
			}
			b.WriteString(part)
			i++
		}
		bound = b.String()
	}
	serverStatements.Store(key, bound)
	return bound
}
func (q queries) ExecContext(ctx context.Context, stmt string, args ...any) (sql.Result, error) {
	return q.conn.ExecContext(ctx, q.bind(stmt), args...)
}
func (q queries) QueryRowContext(ctx context.Context, stmt string, args ...any) *sql.Row {
	return q.conn.QueryRowContext(ctx, q.bind(stmt), args...)
}
func (q queries) QueryContext(ctx context.Context, stmt string, args ...any) (*sql.Rows, error) {
	return q.conn.QueryContext(ctx, q.bind(stmt), args...)
}
