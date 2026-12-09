package execution

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"pgregory.net/rapid"
)

func TestNamespaceWakeIsolation(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			now := time.Date(2030, 1, 7, 9, 0, 0, 0, time.UTC)
			var open func() (Store, error)
			if backend == "sqlite" {
				path := filepath.Join(t.TempDir(), "namespace.sqlite")
				open = func() (Store, error) { return OpenSQLiteStore(ctx, path) }
			} else {
				dsn := dbtest.DSN(t, backend)
				open = func() (Store, error) { return OpenServerStore(ctx, backend, dsn) }
			}
			var incoming Signal
			openService := func() *Service {
				store, err := open()
				check(t, err)
				t.Cleanup(func() { _ = store.Close() })
				s, err := NewService(store, Config{
					Runner:        programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil }),
					MaxConcurrent: 2,
				})
				check(t, err)
				s.config.DecodeSignal = func(Delivery) (Signal, error) { return incoming, nil }
				s.setTestClock(func() time.Time { return now })
				return s
			}
			s := openService()
			type waiting struct {
				task    Task
				attempt AttemptInput
				binding InboxBinding
				signal  Signal
			}
			var waits [2]waiting
			for i, namespace := range []string{"alpha", "beta"} {
				owner := identity.Actor{Namespace: namespace, Principal: testOwner.Principal}
				request := signalSpec()
				request.WorkspaceID = "workspace-" + namespace
				task, err := s.CreateTask(ctx, owner, "same-task-key", request)
				check(t, err)
				replayed, err := s.CreateTask(ctx, owner, "same-task-key", request)
				check(t, err)
				if replayed.ID != task.ID || replayed.Spec.WorkspaceID != request.WorkspaceID {
					t.Fatalf("task replay in %s returned %+v", namespace, replayed)
				}
				run, err := s.StartRun(ctx, owner, task.ID, "same-run-key", []byte(namespace))
				check(t, err)
				prior, err := s.StartRun(ctx, owner, task.ID, "same-run-key", []byte(namespace))
				check(t, err)
				if prior.ID != run.ID || string(prior.Input) != namespace {
					t.Fatalf("run replay in %s returned %+v", namespace, prior)
				}
				attempt := claimRun(t, s, run.ID)
				check(t, s.PrepareWait(ctx, owner, run.ID, attempt.Attempt.ID, "same-wait"))
				waits[i] = waiting{task: task, attempt: attempt,
					binding: InboxBinding{TaskID: task.ID, Owner: owner, Subscription: request.SignalSubscriptionID},
					signal:  Signal{RunID: run.ID, WaitKey: "same-wait", Payload: []byte("payload-" + namespace)},
				}
			}
			a, b := waits[0], waits[1]
			_, err := s.GetTask(ctx, b.task.Owner, a.task.ID)
			wantError(t, err, ErrNotFound)
			_, err = s.ListRuns(ctx, a.task.Owner, b.task.ID)
			wantError(t, err, ErrNotFound)
			wantError(t, s.CheckpointAttempt(ctx, a.task.Owner, b.signal.RunID, b.attempt.Attempt.ID, []byte("foreign")), ErrNotFound)
			wantError(t, s.ParkAttempt(ctx, a.task.Owner, b.signal.RunID, b.attempt.Attempt.ID, b.signal.WaitKey), ErrNotFound)
			park := func(w waiting) {
				check(t, s.ParkAttempt(ctx, w.task.Owner, w.signal.RunID, w.attempt.Attempt.ID, w.signal.WaitKey))
			}
			park(a)
			incoming = a.signal
			wrongScope := &oneDelivery{delivery: event(b.task, "same-message"), ack: func(Lease) error {
				t.Fatal("foreign lease acknowledged")
				return nil
			}}
			wantError(t, s.consumeInbox(ctx, wrongScope, a.binding), ErrInvalidSignal)
			state, err := s.GetRun(ctx, a.task.Owner, a.signal.RunID)
			check(t, err)
			if state.Status != RunWaiting {
				t.Fatalf("foreign lease changed the waiting run: %+v", state)
			}
			deliver := func(w waiting, token string, ackErr error) {
				incoming = w.signal
				d := event(w.task, "same-message")
				d.Token = token
				acked := false
				inbox := &oneDelivery{delivery: d, ack: func(lease Lease) error {
					if lease != d.Lease {
						t.Fatalf("settlement changed the origin lease: %+v, want %+v", lease, d.Lease)
					}
					acked = true
					return ackErr
				}}
				check(t, s.consumeInbox(ctx, inbox, w.binding))
				if !acked {
					t.Fatalf("committed delivery %q was not acknowledged", token)
				}
			}
			deliver(a, "lost-ack", ErrStaleLease)
			first := claimRun(t, s, a.signal.RunID)
			if first.Attempt.Number != 2 || string(first.Run.Signal) != string(a.signal.Payload) {
				t.Fatalf("park-before-wake did not resume with its own payload: %+v", first)
			}
			check(t, s.finishProgram(ctx, first, Outcome{}, nil))
			check(t, s.Close())
			s = openService()
			deliver(a, "redelivery", nil)
			deliver(b, "independent-delivery", nil)
			park(b)
			second := claimRun(t, s, b.signal.RunID)
			if second.Attempt.Number != 2 || string(second.Run.Signal) != string(b.signal.Payload) {
				t.Fatalf("wake-before-park did not resume with its own payload: %+v", second)
			}
			state, err = s.GetRun(ctx, a.task.Owner, a.signal.RunID)
			check(t, err)
			if state.Status != RunSucceeded || state.AttemptCount != 2 {
				t.Fatalf("redelivery moved the committed run after restart: %+v", state)
			}
		})
	}
}

func TestExecutionRefusesLegacyServerSchema(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			dsn := dbtest.DSN(t, driver)
			db, err := serverdb.Open(ctx, driver, dsn)
			check(t, err)
			t.Cleanup(func() { check(t, db.Close()) })
			_, err = db.ExecContext(ctx, `CREATE TABLE execution_tasks (tenant VARCHAR(64) NOT NULL)`)
			check(t, err)
			_, err = db.ExecContext(ctx, `INSERT INTO execution_tasks (tenant) VALUES ('unchanged')`)
			check(t, err)
			store, err := OpenServerStore(ctx, driver, dsn)
			if store != nil {
				_ = store.Close()
			}
			wantError(t, err, schemainit.ErrIncompatible)
			var prior string
			check(t, db.QueryRowContext(ctx, `SELECT tenant FROM execution_tasks`).Scan(&prior))
			if prior != "unchanged" {
				t.Fatalf("opening legacy schema changed its task to %q", prior)
			}
			catalog := `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = CURRENT_SCHEMA()`
			if driver == "mysql" {
				catalog = `SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()`
			}
			var tables int
			check(t, db.QueryRowContext(ctx, catalog).Scan(&tables))
			if tables != 1 {
				t.Fatalf("opening legacy schema left %d tables; want the original table only", tables)
			}
		})
	}
}

func TestNamespaceReservationModel(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := rt.Context()
		s := openModelService(rt, filepath.Join(t.TempDir(), "namespace-model.sqlite"))
		defer func() { check(rt, s.Close()) }()
		type reservation struct {
			taskID    string
			workspace string
		}
		oracle := make(map[identity.Actor]reservation)
		for i := range rapid.IntRange(2, 18).Draw(rt, "operations") {
			actor := identity.Actor{
				Namespace: rapid.SampledFrom([]string{"alpha", "beta", "gamma"}).Draw(rt, "namespace"),
				Principal: identity.Principal{Kind: identity.User, SubjectID: rapid.SampledFrom([]string{"one", "two"}).Draw(rt, "owner")},
			}
			request := signalSpec()
			request.WorkspaceID = fmt.Sprintf("workspace-%d", i)
			prior, exists := oracle[actor]
			if exists && rapid.Bool().Draw(rt, "exact replay") {
				request.WorkspaceID = prior.workspace
			}
			task, err := s.CreateTask(ctx, actor, "same-reservation", request)
			switch {
			case !exists:
				check(rt, err)
				oracle[actor] = reservation{task.ID, request.WorkspaceID}
			case request.WorkspaceID != prior.workspace:
				checkModelError(rt, err, ErrConflict)
			default:
				check(rt, err)
				if task.ID != prior.taskID || task.Spec.WorkspaceID != prior.workspace {
					rt.Fatalf("replay in %+v returned %+v, want %+v", actor, task, prior)
				}
			}
			for owner, entry := range oracle {
				got, err := s.GetTask(ctx, actor, entry.taskID)
				if actor != owner {
					checkModelError(rt, err, ErrNotFound)
				} else {
					check(rt, err)
					if got.Owner != actor || got.Spec.WorkspaceID != entry.workspace {
						rt.Fatalf("lookup returned %+v, want owner %+v and workspace %q", got, actor, entry.workspace)
					}
				}
			}
		}
	})
}
