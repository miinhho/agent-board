package execution

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"modernc.org/sqlite"
)

func TestSignalAndParkOverlapInBothCommitOrders(t *testing.T) {
	for _, firstAction := range []string{"signal", "park"} {
		t.Run(firstAction+"-first", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			path := filepath.Join(t.TempDir(), "overlapping-wait.sqlite")
			a, b := testOpen(t, path), testOpen(t, path)
			task := makeTask(t, a, "task", signalSpec())
			run := makeRun(t, a, task, "run", nil)
			in := claimRun(t, a, run.ID)
			check(t, a.PrepareWait(ctx, testOwner, run.ID, in.Attempt.ID, "wait"))

			delivery := event(task, "signal")
			signal := Signal{RunID: run.ID, WaitKey: "wait", Payload: []byte("wake-up value")}
			accept := func(s *Service) error {
				id, err := s.acceptSignal(ctx, task, delivery, signal)
				if err == nil && id != run.ID {
					return fmt.Errorf("signal returned wrong Run %q", id)
				}
				return err
			}
			park := func(s *Service) error { return s.ParkAttempt(ctx, testOwner, run.ID, in.Attempt.ID, signal.WaitKey) }
			first, second := accept, park
			if firstAction == "park" {
				first, second = park, accept
			}

			// Hold the first write at COMMIT until the other Service enters SQLite's BEGIN.
			releaseCommit := make(chan struct{})
			firstCommitting := watchSQLTransaction(t, ctx, a, "COMMIT", releaseCommit)
			secondStarting := watchSQLTransaction(t, ctx, b, "BEGIN", nil)
			finished := make(chan error, 2)
			go func() { finished <- first(a) }()
			awaitTransaction(t, ctx, firstCommitting, "first COMMIT")
			go func() { finished <- second(b) }()
			awaitTransaction(t, ctx, secondStarting, "second BEGIN while first COMMIT is held")
			close(releaseCommit)
			for range 2 {
				select {
				case err := <-finished:
					check(t, err)
				case <-ctx.Done():
					t.Fatalf("overlapping operations did not both finish: %v", ctx.Err())
				}
			}
			check(t, accept(b)) // The same receipt must not create another wake.
			if got := readRun(t, a, run.ID); got.Status != RunQueued || string(got.Signal) != string(signal.Payload) {
				t.Fatalf("overlapping park and signal lost the wake: %+v", got)
			}
			if jobs := dispatchJobs(t, a); len(jobs) != 2 {
				t.Fatalf("expected initial dispatch and one wake dispatch, got %d jobs", len(jobs))
			}
			check(t, a.Close())
			check(t, b.Close())

			resumed := make(chan AttemptInput, 1)
			s := testOpen(t, path, func(cfg *Config) {
				cfg.Runner = programFunc(func(_ context.Context, in AttemptInput) (Outcome, error) {
					resumed <- in
					return Outcome{}, nil
				})
			})
			check(t, s.Start(t.Context()))
			next := awaitAttempt(t, resumed)
			if next.Run.ID != run.ID || next.Attempt.Number != 2 || string(next.Run.Signal) != string(signal.Payload) {
				t.Fatalf("unexpected attempt resuming durable wake: %+v", next)
			}
			eventually(t, "resumed Run success", func() bool { return readRun(t, s, run.ID).Status == RunSucceeded })
			history, err := s.ListAttempts(t.Context(), testOwner, run.ID)
			check(t, err)
			if len(history) != 2 || history[0].Status != AttemptWaiting || history[1].Status != AttemptSucceeded {
				t.Fatalf("expected exactly one resumed attempt: %+v", history)
			}
		})
	}
}

func watchSQLTransaction(t *testing.T, ctx context.Context, s *Service, statement string, proceed <-chan struct{}) <-chan struct{} {
	t.Helper()
	reached := make(chan struct{}, 1)
	conn, err := s.db.Conn(ctx)
	check(t, err)
	check(t, conn.Raw(func(raw any) error {
		return raw.(sqlite.AuthorizerRegisterer).RegisterAuthorizer(func(action sqlite.AuthorizerActionCode, arg, _, _, _ string) sqlite.AuthorizerReturnCode {
			if action == sqlite.AuthTransaction && arg == statement {
				select {
				case reached <- struct{}{}:
				default:
				}
				if proceed != nil {
					select {
					case <-proceed:
					case <-ctx.Done():
						return sqlite.AuthorizerDeny
					}
				}
			}
			return sqlite.AuthorizerOK
		})
	}))
	check(t, conn.Close())
	return reached
}

func awaitTransaction(t *testing.T, ctx context.Context, reached <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatalf("did not reach %s: %v", description, ctx.Err())
	}
}
