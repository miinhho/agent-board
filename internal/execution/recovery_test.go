package execution

import (
	"bufio"
	"compress/gzip"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

type oneDelivery struct {
	delivery Delivery
	ack      func(Lease) error
	claimed  bool
}

func (i *oneDelivery) Claim(_ context.Context, subscription string) (Delivery, bool, error) {
	if i.claimed || subscription != i.delivery.SubscriptionID {
		return Delivery{}, false, nil
	}
	i.claimed = true
	return i.delivery, true, nil
}

func (i *oneDelivery) Ack(_ context.Context, lease Lease) error { return i.ack(lease) }

func (*oneDelivery) Reject(_ context.Context, _ Lease, reason string) error {
	return fmt.Errorf("unexpected rejection: %s", reason)
}

func decodeEvent(d Delivery) (Signal, error) { return Signal{Payload: d.Payload}, nil }

const crashPointEnv = "AGENT_BOARD_TEST_EXECUTION_CRASH"

func TestEventDispatchSurvivesProcessCrash(t *testing.T) {
	for _, point := range []string{"before-commit", "before-ack"} {
		t.Run(point, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "crash.sqlite")
			s := testOpen(t, path)
			spec := signalSpec()
			spec.Schedule.Kind = ScheduleEvent
			task := makeTask(t, s, "event", spec)
			check(t, s.Close())
			killAtMilestone(t, point, path, task.ID)

			var invocations atomic.Int32
			s = testOpen(t, path, func(cfg *Config) {
				cfg.Runner = programFunc(func(_ context.Context, in AttemptInput) (Outcome, error) {
					invocations.Add(1)
					if in.Run.Owner != task.Owner || string(in.Run.Input) != "event payload" {
						return Outcome{ExitCode: 42}, nil
					}
					return Outcome{}, nil
				})
			})
			runs, err := s.ListRuns(t.Context(), testOwner, task.ID)
			check(t, err)
			want := 0
			if point == "before-ack" {
				want = 1
			}
			if len(runs) != want {
				t.Fatalf("after %s crash: %d Runs; want %d", point, len(runs), want)
			}
			replay := func(expectedID string, status RunStatus, attempts int) string {
				delivery := crashDelivery(task)
				delivery.Token = "redelivered lease"
				var acknowledged string
				inbox := &oneDelivery{delivery: delivery, ack: func(lease Lease) error {
					if lease != delivery.Lease {
						return fmt.Errorf("settled lease %+v, want %+v", lease, delivery.Lease)
					}
					visible, err := s.ListRuns(t.Context(), testOwner, task.ID)
					if err != nil {
						return err
					}
					if len(visible) != 1 || visible[0].Status != status || visible[0].AttemptCount != attempts ||
						(expectedID != "" && visible[0].ID != expectedID) {
						return fmt.Errorf("redelivery has no single matching Run at ACK: %+v", visible)
					}
					acknowledged = visible[0].ID
					return nil
				}}
				s.config.DecodeSignal = decodeEvent
				check(t, s.consumeInbox(t.Context(), inbox, bindingForTask(task)))
				if acknowledged == "" {
					t.Fatal("redelivered signal was not acknowledged")
				}
				return acknowledged
			}
			var runID string
			if point == "before-commit" {
				_, err := s.store.(*sqliteStore).db.ExecContext(t.Context(), `DROP TRIGGER test_signal_barrier`)
				check(t, err)
				runID = replay("", RunQueued, 0)
			} else {
				runID = runs[0].ID
			}
			check(t, s.Start(t.Context()))
			eventually(t, "event Run success", func() bool { return readRun(t, s, runID).Status == RunSucceeded })
			if invocations.Load() != 1 || readRun(t, s, runID).AttemptCount != 1 {
				t.Fatal("expected one program invocation for the committed event")
			}
			if point == "before-ack" {
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				check(t, s.Stop(ctx))
				check(t, s.Close())

				s = testOpen(t, path)
				replay(runID, RunSucceeded, 1)

			}
		})
	}
}

func killAtMilestone(t *testing.T, point, path, resourceID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	executable, err := os.Executable()
	check(t, err)
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestExecutionCrashChild$")
	cmd.Env = append(os.Environ(), crashPointEnv+"="+point, "AGENT_BOARD_EXECUTION_DB="+path, "AGENT_BOARD_EXECUTION_RESOURCE="+resourceID)
	cmd.Stderr = os.Stderr
	_, err = cmd.StdinPipe()
	check(t, err)
	stdout, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	milestone := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		if scanner.Scan() {
			milestone <- scanner.Text()
		} else {
			close(milestone)
		}
	}()
	select {
	case got := <-milestone:
		if got != point {
			t.Fatalf("child reported %q, want crash milestone %q", got, point)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for crash milestone %q: %v", point, ctx.Err())
	}
	check(t, cmd.Process.Kill())
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) {
		t.Fatalf("killed child did not exit unsuccessfully: %v", err)
	}
}

func crashDelivery(task Task) Delivery {
	d := event(task, "original-message")
	d.Payload = []byte("event payload")
	return d
}

func TestExecutionCrashChild(t *testing.T) {
	point := os.Getenv(crashPointEnv)
	if point == "" {
		t.Skip("only run by the crash test")
	}
	barrier := func() error {
		if _, err := fmt.Fprintln(os.Stdout, point); err != nil {
			return err
		}
		var b [1]byte
		_, err := os.Stdin.Read(b[:])
		return fmt.Errorf("crash barrier returned instead of child being killed: %v", err)
	}
	path, id := os.Getenv("AGENT_BOARD_EXECUTION_DB"), os.Getenv("AGENT_BOARD_EXECUTION_RESOURCE")
	if point == "checkpoint" {
		crashWhileRunning(t, path, id, barrier)
		return
	}
	if point == "before-commit" {
		check(t, sqlite.RegisterScalarFunction("test_execution_crash", 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
			return nil, barrier()
		}))
	}
	s := testOpen(t, path)
	task, err := s.GetTask(t.Context(), testOwner, id)
	check(t, err)
	if point == "before-commit" {
		// The production transaction must have written both rows before pausing.
		_, err := s.store.(*sqliteStore).db.ExecContext(t.Context(), `CREATE TRIGGER test_signal_barrier AFTER INSERT ON execution_receipts
			WHEN EXISTS (SELECT 1 FROM execution_runs WHERE id = NEW.run_id AND status = 'queued')
			BEGIN SELECT test_execution_crash(); END`)
		check(t, err)
	}
	s.config.DecodeSignal = decodeEvent
	check(t, s.consumeInbox(t.Context(), &oneDelivery{delivery: crashDelivery(task), ack: func(Lease) error {
		if point != "before-ack" {
			return errors.New("signal reached ACK without entering the pre-commit barrier")
		}
		return barrier()
	}}, bindingForTask(task)))
	t.Fatalf("unreached crash milestone %q", point)
}

func crashWhileRunning(t *testing.T, path, runID string, barrier func() error) {
	t.Helper()
	returned := make(chan error, 1)
	s := testOpen(t, path, func(cfg *Config) {
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			if in.Run.ID != runID {
				returned <- fmt.Errorf("unexpected Run %q at checkpoint barrier", in.Run.ID)
			} else if err := in.SaveCheckpoint(ctx, []byte("committed progress")); err != nil {
				returned <- err
			} else {
				returned <- barrier()
			}
			return Outcome{}, nil
		})
	})
	check(t, s.Start(t.Context()))
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	select {
	case err := <-returned:
		t.Fatalf("checkpoint crash barrier was not held: %v", err)
	case <-ctx.Done():
		t.Fatal("checkpoint crash barrier was not reached")
	}
}

func TestFailedClaimRollsBackAttemptAndPreservesDispatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rollback.sqlite")
	s := testOpen(t, path)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", []byte("original"))
	_, err := s.store.(*sqliteStore).db.ExecContext(t.Context(), `CREATE TRIGGER fail_claim BEFORE UPDATE OF status ON execution_runs WHEN NEW.status = 'running' BEGIN SELECT RAISE(ABORT,'claim fault'); END`)
	check(t, err)
	_, err = s.store.Claim(t.Context(), s.config.MaxConcurrent)
	if err == nil || !strings.Contains(err.Error(), "claim fault") {
		t.Fatalf("expected injected claim failure, got %v", err)
	}
	check(t, s.Close())
	s = testOpen(t, path)
	attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
	check(t, err)
	if got := readRun(t, s, run.ID); got.Status != RunQueued || got.ActiveAttemptID != "" || got.AttemptCount != 0 || len(attempts) != 0 {
		t.Fatalf("partial claim after reopen: %+v, attempts %+v", got, attempts)
	}
	_, err = s.store.(*sqliteStore).db.ExecContext(t.Context(), `DROP TRIGGER fail_claim`)
	check(t, err)
	claimed := claimRun(t, s, run.ID)
	if claimed.Attempt.Number != 1 || string(claimed.Run.Input) != "original" {
		t.Fatalf("lost committed dispatch: %+v", claimed)
	}
}

func TestInterruptedAttemptResumesCheckpointAfterLeaseExpiry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempt.sqlite")
	s := testOpen(t, path)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", []byte("original input"))
	check(t, s.Close())
	killAtMilestone(t, "checkpoint", path, run.ID)

	resumed := make(chan AttemptInput, 1)
	finish := make(chan struct{})
	s = testOpen(t, path, func(cfg *Config) {
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			resumed <- in
			select {
			case <-finish:
				return Outcome{}, nil
			case <-ctx.Done():
				return Outcome{}, ctx.Err()
			}
		})
	})
	now := fixedClock(s)
	reopened := readRun(t, s, run.ID)
	attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
	check(t, err)
	if reopened.Status != RunRunning || len(attempts) != 1 || reopened.ActiveAttemptID != attempts[0].ID ||
		attempts[0].Status != AttemptRunning || string(reopened.Checkpoint) != "committed progress" {
		t.Fatalf("crash lost the live lease or committed checkpoint: Run %+v; attempts %+v", reopened, attempts)
	}
	old := AttemptInput{Run: reopened, Attempt: attempts[0], Spec: task.Spec}
	*now = old.Attempt.Deadline
	check(t, s.Start(t.Context()))
	next := awaitAttempt(t, resumed)
	if next.Attempt.ID == old.Attempt.ID || next.Attempt.Number != 2 || next.Run.Owner != testOwner || next.Run.Failures != 1 ||
		string(next.Run.Checkpoint) != "committed progress" || string(next.Run.Input) != "original input" || !next.Run.Deadline.Equal(run.Deadline) {
		t.Fatalf("recovered attempt did not preserve Run identity, deadline and progress: %+v", next)
	}
	wantError(t, s.finishProgram(t.Context(), old, Outcome{}, nil), ErrStaleAttempt)
	wantError(t, s.CheckpointAttempt(t.Context(), testOwner, run.ID, old.Attempt.ID, []byte("stale write")), ErrStaleAttempt)
	close(finish)
	eventually(t, "resumed Run success", func() bool { return readRun(t, s, run.ID).Status == RunSucceeded })
	attempts, err = s.ListAttempts(t.Context(), testOwner, run.ID)
	check(t, err)
	if len(attempts) != 2 || attempts[0].Status != AttemptExpired || attempts[1].Status != AttemptSucceeded {
		t.Fatalf("attempt history after recovery = %+v", attempts)
	}
}

func TestOrphanedAttemptBacklogWakesBeforePollAndSettlesDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const count = 33 // Reconciliation reads at most 32 expired leases per pass.
		const lease = 10 * time.Second
		path := filepath.Join(t.TempDir(), "orphan.sqlite")
		cfg := func(cfg *Config) { cfg.MaxConcurrent = count; cfg.PollInterval = time.Hour }
		s := testOpen(t, path, cfg)
		taskSpec := spec()
		taskSpec.AttemptTimeout = lease
		taskSpec.RetryDelay = taskSpec.RunTimeout
		task := makeTask(t, s, "task", taskSpec)
		var runs []Run
		var leaseEnd time.Time
		for i := range count {
			run := makeRun(t, s, task, fmt.Sprint(i), nil)
			leaseEnd = claimRun(t, s, run.ID).Attempt.Deadline
			runs = append(runs, run)
		}
		check(t, s.Close())
		s = testOpen(t, path, cfg)
		check(t, s.Start(t.Context()))
		synctest.Wait()
		for _, run := range runs {
			if got := readRun(t, s, run.ID); got.Status != RunRunning || got.Failures != 0 {
				t.Fatalf("restart revoked a live lease: %+v", got)
			}
		}
		time.Sleep(time.Until(leaseEnd))
		synctest.Wait()
		for _, run := range runs {
			if got := readRun(t, s, run.ID); got.Status != RunQueued || got.Failures != 1 || got.AttemptCount != 1 || !got.ReadyAt.Equal(run.Deadline) {
				t.Fatalf("expired lease not settled before poll: %+v", got)
			}
			attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
			check(t, err)
			if len(attempts) != 1 || attempts[0].Status != AttemptExpired || !attempts[0].FinishedAt.Equal(leaseEnd) {
				t.Fatalf("wrong expired attempt: %+v", attempts)
			}
		}
		time.Sleep(time.Until(runs[0].Deadline))
		synctest.Wait()
		for _, run := range runs {
			if got := readRun(t, s, run.ID); got.Status != RunDeadlineExceeded || got.Failures != 1 || got.AttemptCount != 1 || !got.FinishedAt.Equal(run.Deadline) {
				t.Fatalf("deadline backlog not settled at deadline: %+v", got)
			}
		}
	})
}

func TestFailedReconcileDoesNotMaskFutureRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const attemptLease = 2 * time.Second
		path := filepath.Join(t.TempDir(), "failed-reconcile.sqlite")
		s := testOpen(t, path)
		taskSpec := spec()
		taskSpec.AttemptTimeout = attemptLease
		taskSpec.RetryDelay = 10 * time.Second
		task := makeTask(t, s, "task", taskSpec)
		poisoned := makeRun(t, s, task, "poisoned", nil)
		claimRun(t, s, poisoned.ID)
		healthy := makeRun(t, s, task, "healthy", nil)
		check(t, s.finishProgram(t.Context(), claimRun(t, s, healthy.ID), Outcome{ExitCode: 1}, nil))
		retry := readRun(t, s, healthy.ID)

		_, err := s.store.(*sqliteStore).db.ExecContext(t.Context(), `CREATE TRIGGER fail_attempt_expiry BEFORE UPDATE OF failures ON execution_runs
			WHEN OLD.status = 'running' BEGIN SELECT RAISE(ABORT, 'forced expiry error'); END`)
		check(t, err)
		check(t, s.Close())

		time.Sleep(attemptLease)
		s = testOpen(t, path, func(cfg *Config) { cfg.PollInterval = time.Hour })
		check(t, s.Start(t.Context()))
		synctest.Wait()
		if got := readRun(t, s, healthy.ID); got.Status != RunQueued || got.AttemptCount != 1 {
			t.Fatalf("retry started before its ready time: %+v", got)
		}

		time.Sleep(time.Until(retry.ReadyAt))
		synctest.Wait()
		if got := readRun(t, s, healthy.ID); got.Status != RunSucceeded || got.AttemptCount != 2 ||
			got.Failures != 1 || !got.FinishedAt.Equal(retry.ReadyAt) {
			t.Fatalf("failed expiry masked the healthy retry: %+v", got)
		}
		if got := readRun(t, s, poisoned.ID); got.Status != RunRunning || got.Failures != 0 {
			t.Fatalf("failed expiry did not roll back: %+v", got)
		}
	})
}

func TestGracefulStopPreservesActiveLeaseUntilRestartRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "graceful-stop.sqlite")
	started := make(chan AttemptInput, 1)
	interrupted := make(chan error, 1)
	s := testOpen(t, path, func(cfg *Config) {
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			started <- in
			<-ctx.Done()
			interrupted <- ctx.Err()
			return Outcome{ExitCode: 42}, nil
		})
	})
	fixedClock(s)
	spec := spec()
	spec.AttemptTimeout = 30 * time.Second
	task := makeTask(t, s, "task", spec)
	run := makeRun(t, s, task, "run", nil)
	check(t, s.Start(t.Context()))
	active := awaitAttempt(t, started)
	if got := readRun(t, s, run.ID); got.Status != RunRunning || got.ActiveAttemptID != active.Attempt.ID {
		t.Fatalf("expected the original Run to have a live attempt before Stop: %+v", got)
	}
	stopCtx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	check(t, s.Stop(stopCtx))
	select {
	case err := <-interrupted:
		wantError(t, err, context.Canceled)
	default:
		t.Fatal("Stop returned before the runner observed cancellation")
	}
	check(t, s.Close())

	s = testOpen(t, path)
	now := fixedClock(s)
	*now = active.Attempt.Deadline.Add(-time.Microsecond)
	check(t, s.store.Reconcile(t.Context()))
	held := readRun(t, s, run.ID)
	attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
	check(t, err)
	if held.Status != RunRunning || held.ActiveAttemptID != active.Attempt.ID || held.Failures != 0 ||
		held.ExitCode != nil || !held.FinishedAt.IsZero() || len(attempts) != 1 ||
		attempts[0].ID != active.Attempt.ID || attempts[0].Status != AttemptRunning ||
		attempts[0].ExitCode != nil || !attempts[0].FinishedAt.IsZero() || !attempts[0].Deadline.Equal(active.Attempt.Deadline) {
		t.Fatalf("graceful Stop settled a still-valid lease as a result: Run %+v; attempts %+v", held, attempts)
	}

	*now = active.Attempt.Deadline
	check(t, s.Start(t.Context()))
	eventually(t, "Run success after the interrupted lease expires", func() bool {
		return readRun(t, s, run.ID).Status == RunSucceeded
	})
	attempts, err = s.ListAttempts(t.Context(), testOwner, run.ID)
	check(t, err)
	if len(attempts) != 2 || attempts[0].ID != active.Attempt.ID || attempts[0].Status != AttemptExpired ||
		attempts[0].ExitCode != nil || attempts[1].ID == active.Attempt.ID || attempts[1].Status != AttemptSucceeded {
		t.Fatalf("restart did not expire the original lease and complete a fresh attempt: %+v", attempts)
	}
}

func awaitAttempt(t *testing.T, attempts <-chan AttemptInput) AttemptInput {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	select {
	case attempt := <-attempts:
		return attempt
	case <-ctx.Done():
		t.Fatalf("waiting for program attempt: %v", ctx.Err())
		return AttemptInput{}
	}
}

func TestSQLiteClaimsShareLimitAndBoundWriterContention(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "concurrent.sqlite")
	limit := func(cfg *Config) { cfg.MaxConcurrent = 1 }
	a, b := testOpen(t, path, limit), testOpen(t, path, limit)
	task := makeTask(t, a, "task", spec())
	first := makeRun(t, a, task, "first", nil)

	lock, err := a.store.(*sqliteStore).db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = lock.Rollback() }()
	_, err = b.StartRun(ctx, testOwner, task.ID, "second", nil)
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_BUSY {
		t.Fatalf("contending writer error = %v; want SQLITE_BUSY while the other transaction owns the file", err)
	}
	check(t, lock.Rollback())
	second := makeRun(t, b, task, "second", nil)

	type claim struct {
		in  ClaimedAttempt
		err error
	}
	start, claims := make(chan struct{}), make(chan claim, 2)
	for _, svc := range []*Service{a, b} {
		go func() {
			<-start
			in, err := svc.store.Claim(ctx, svc.config.MaxConcurrent)
			claims <- claim{in, err}
		}()
	}
	close(start)
	var active AttemptInput
	for range 2 {
		select {
		case result := <-claims:
			check(t, result.err)
			if result.in.Attempt.ID != "" {
				if active.Attempt.ID != "" {
					t.Fatalf("two local services exceeded the shared lease limit: %+v and %+v", active.Attempt, result.in.Attempt)
				}
				active = result.in.AttemptInput
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if active.Attempt.ID == "" || active.Run.ID != first.ID && active.Run.ID != second.ID {
		t.Fatalf("no eligible Run claimed: %+v", active)
	}
	canceled, err := b.CancelRun(ctx, testOwner, active.Run.ID)
	check(t, err)
	if canceled.Status != RunCanceled || canceled.ActiveAttemptID != "" {
		t.Fatalf("logical cancellation did not revoke the lease: %+v", canceled)
	}
	wantError(t, a.finishProgram(ctx, active, Outcome{}, nil), ErrStaleAttempt)
	next, err := a.store.Claim(ctx, a.config.MaxConcurrent)
	check(t, err)
	if next.Attempt.ID == "" || next.Run.ID == active.Run.ID {
		t.Fatalf("cancellation did not release capacity to the other Run: %+v", next)
	}
}

func restoreRiverFixture(t *testing.T, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "upgrade.sqlite")
	fixture, err := os.Open(filepath.Join("testdata", name+".sqlite.gz"))
	check(t, err)
	gz, err := gzip.NewReader(fixture)
	check(t, err)
	db, err := os.Create(path)
	check(t, err)
	_, err = io.Copy(db, gz)
	check(t, errors.Join(err, db.Close(), gz.Close(), fixture.Close()))
	return path
}

// testdata/legacy.sqlite.gz is a closed Execution database produced by the
// River-backed service at b1cb3b8: one pending dispatch, one accepted dispatch
// and one checkpointed active Attempt, all at the fixed time below.
func TestUpgradeRiverDeploymentPreservesDispatchAndLeases(t *testing.T) {
	path := restoreRiverFixture(t, "legacy")
	s := testOpen(t, path)
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	now := fixedClock(s)
	*now = base
	task := makeTask(t, s, "upgrade", spec())
	active := makeRun(t, s, task, "active", nil)
	if active.Status != RunRunning || active.AttemptCount != 1 || string(active.Checkpoint) != "retained progress" {
		t.Fatalf("lost active lease: %+v", active)
	}
	seen := map[string]bool{}
	for range 2 {
		in, err := s.store.Claim(t.Context(), s.config.MaxConcurrent)
		check(t, err)
		key := string(in.Run.Input)
		if (key != "accepted" && key != "pending") || seen[key] || in.Attempt.Number != 1 || in.Run.Failures != 0 {
			t.Fatalf("incorrect migrated dispatch: %+v", in)
		}
		seen[key] = true
		check(t, s.finishProgram(t.Context(), in.AttemptInput, Outcome{}, nil))
	}
	check(t, s.Close())
	s = testOpen(t, path)
	now = fixedClock(s)
	*now = base
	check(t, s.store.Reconcile(t.Context()))
	in, err := s.store.Claim(t.Context(), s.config.MaxConcurrent)
	check(t, err)
	if in.Attempt.ID != "" {
		t.Fatalf("upgrade replayed an existing lease or completed Run: %+v", in)
	}
	*now = base.Add(task.Spec.AttemptTimeout)
	check(t, s.store.Reconcile(t.Context()))
	resumed := claimRun(t, s, active.ID)
	if resumed.Attempt.Number != 2 || resumed.Attempt.ID == active.ActiveAttemptID || string(resumed.Run.Checkpoint) != "retained progress" {
		t.Fatalf("failed to recover prior running attempt: %+v", resumed)
	}
}

func TestIdleWorkerDiscoversPeerDispatch(t *testing.T) {
	const dbEnv = "AGENT_BOARD_TEST_PEER_WRITER_DB"
	const startEnv = "AGENT_BOARD_TEST_PEER_WRITER_TIME"
	const delay = 935 * time.Millisecond
	const window = 10 * time.Millisecond
	if path := os.Getenv(dbEnv); path != "" {
		start, err := time.Parse(time.RFC3339Nano, os.Getenv(startEnv))
		check(t, err)
		writer := testOpen(t, path)
		writer.setTestClock(func() time.Time { return start })
		spec := spec()
		spec.Schedule = Schedule{Kind: ScheduleOnce, At: start.Add(delay)}
		spec.RunTimeout = window
		makeTask(t, writer, "peer-only", spec)
		return // Exit the writer process without starting a consumer.
	}

	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "peer.sqlite")
		started := make(chan AttemptInput, 1)
		worker := testOpen(t, path, func(cfg *Config) {
			cfg.PollInterval = 5 * time.Second
			cfg.Runner = programFunc(func(_ context.Context, in AttemptInput) (Outcome, error) {
				started <- in
				return Outcome{}, nil
			})
		})
		check(t, worker.Start(t.Context()))
		synctest.Wait() // The worker has finished its empty startup pass.
		// SQLite BEGIN takes the writer lock. Idle discovery must not contend
		// for it between maintenance passes.
		begin := watchSQLTransaction(t, t.Context(), worker, "BEGIN", nil)
		time.Sleep(350 * time.Millisecond)
		synctest.Wait()
		select {
		case <-begin:
			t.Fatal("idle worker tried to reserve the SQLite writer")
		default:
		}

		start := time.Now()
		executable, err := os.Executable()
		check(t, err)
		cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestIdleWorkerDiscoversPeerDispatch$")
		cmd.Env = append(os.Environ(), dbEnv+"="+path, startEnv+"="+start.Format(time.RFC3339Nano))
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("peer failed to commit: %v\n%s", err, output)
		}
		due := start.Add(delay)
		deadline := due.Add(window)
		time.Sleep(time.Until(deadline))
		synctest.Wait()
		select {
		case in := <-started:
			if !in.Run.ReadyAt.Equal(due) || in.Attempt.StartedAt.Before(due) || !in.Attempt.StartedAt.Before(deadline) {
				t.Fatalf("peer Run started outside its window: %+v", in)
			}
			if run := readRun(t, worker, in.Run.ID); run.Status != RunSucceeded || run.AttemptCount != 1 {
				t.Fatalf("peer Run was not completed once: %+v", run)
			}
		default:
			t.Fatal("idle worker slept through the peer's committed Run")
		}
	})
}

func TestOneShotUsesDurableReadyTimeWithinShortWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "one-shot.sqlite")
		s := testOpen(t, path)
		due := time.Now().Add(900 * time.Millisecond)
		once := spec()
		once.Schedule = Schedule{Kind: ScheduleOnce, At: due}
		once.RunTimeout = 150 * time.Millisecond
		task := makeTask(t, s, "once", once)
		check(t, s.Close())

		started := make(chan AttemptInput, 1)
		s = testOpen(t, path, func(cfg *Config) {
			cfg.PollInterval = 5 * time.Second
			cfg.Runner = programFunc(func(_ context.Context, in AttemptInput) (Outcome, error) {
				started <- in
				return Outcome{}, nil
			})
		})
		check(t, s.Start(t.Context()))
		synctest.Wait()
		time.Sleep(time.Until(due) - time.Microsecond)
		synctest.Wait()
		deadline := due.Add(once.RunTimeout)
		run := readRun(t, s, task.InitialRunID)
		if run.Status != RunQueued || run.AttemptCount != 0 || !run.ReadyAt.Equal(due) || !run.Deadline.Equal(deadline) {
			t.Fatalf("one-shot before its claim window: %+v", run)
		}

		time.Sleep(time.Until(deadline))
		synctest.Wait()
		select {
		case in := <-started:
			if in.Run.ID != run.ID || in.Attempt.StartedAt.Before(due) || !in.Attempt.StartedAt.Before(deadline) {
				t.Fatalf("Run did not start inside its durable claim window: %+v", in)
			}
		default:
			t.Fatalf("program did not start before its deadline: %+v", readRun(t, s, run.ID))
		}
		if got := readRun(t, s, run.ID); got.Status != RunSucceeded || got.AttemptCount != 1 {
			t.Fatalf("one-shot did not succeed on its only attempt: %+v", got)
		}
	})
}

func TestRecurringTaskWakesFromPersistedCadence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "recurring.sqlite")
	s := testOpen(t, path)
	recurring := spec()
	recurring.Schedule = Schedule{Kind: ScheduleRecurring, At: time.Now().Add(700 * time.Millisecond), Every: 10 * time.Second}
	recurring.RunTimeout = 600 * time.Millisecond
	task := makeTask(t, s, "recurring", recurring)
	immediate := spec()
	immediate.Schedule.Kind = ScheduleImmediate
	probe := makeTask(t, s, "probe", immediate)
	check(t, s.Close())

	started := make(chan AttemptInput, 1)
	s = testOpen(t, path, func(cfg *Config) {
		cfg.PollInterval = 5 * time.Second
		cfg.MaxConcurrent = 2
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			select {
			case started <- in:
			case <-ctx.Done():
				return Outcome{}, ctx.Err()
			}
			// The probe must not finish and wake the scheduler during the claim window.
			if in.Run.TaskID == probe.ID {
				<-ctx.Done()
				return Outcome{}, ctx.Err()
			}
			return Outcome{}, nil
		})
	})
	check(t, s.Start(t.Context()))
	early := awaitAttempt(t, started)
	if early.Run.ID != probe.InitialRunID || !early.Attempt.StartedAt.Before(task.Spec.Schedule.At) {
		t.Fatalf("restart did not process the probe before the recurrence: %+v", early)
	}
	in := awaitAttempt(t, started)
	if in.Run.TaskID != task.ID || !in.Run.ReadyAt.Equal(task.Spec.Schedule.At) ||
		in.Attempt.StartedAt.Before(in.Run.ReadyAt) || !in.Attempt.StartedAt.Before(in.Run.Deadline) {
		t.Fatalf("wrong recurring occurrence or claim time: %+v", in)
	}
	eventually(t, "recurring Run success", func() bool {
		return readRun(t, s, in.Run.ID).Status == RunSucceeded
	})
}

func TestCancelRunRequestsProgramCancellation(t *testing.T) {
	started := make(chan AttemptInput, 1)
	interrupted := make(chan error, 1)
	s := testOpen(t, "", func(cfg *Config) {
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			started <- in
			<-ctx.Done()
			interrupted <- ctx.Err()
			return Outcome{}, nil
		})
	})
	task := makeTask(t, s, "task", spec())
	r := makeRun(t, s, task, "run", nil)
	check(t, s.Start(t.Context()))
	a := awaitAttempt(t, started)
	if a.Run.ID != r.ID {
		t.Fatalf("unexpected live Run %q", a.Run.ID)
	}
	canceled, err := s.CancelRun(t.Context(), testOwner, r.ID)
	check(t, err)
	if canceled.Status != RunCanceled || canceled.ActiveAttemptID != "" {
		t.Fatalf("cancel returned a nonterminal Run: %+v", canceled)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	select {
	case err := <-interrupted:
		wantError(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatalf("program did not observe cancellation: %v", ctx.Err())
	}
	attempts, err := s.ListAttempts(ctx, testOwner, r.ID)
	check(t, err)
	if len(attempts) != 1 || attempts[0].ID != a.Attempt.ID || attempts[0].Status != AttemptCanceled {
		t.Fatalf("after cancellation: attempts = %+v", attempts)
	}
}
