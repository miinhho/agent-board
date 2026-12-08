package execution

import (
	"bufio"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riversqlite"
	"github.com/riverqueue/river/rivermigrate"
	"github.com/riverqueue/river/rivertype"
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
			jobs, err := s.queue.JobList(t.Context(), nil)
			check(t, err)
			want := 0
			if point == "before-ack" {
				want = 1
			}
			if len(runs) != want || len(jobs.Jobs) != want {
				t.Fatalf("after %s crash: %d Runs, %d dispatch jobs; want %d of each", point, len(runs), len(jobs.Jobs), want)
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
				_, err := s.db.ExecContext(t.Context(), `DROP TRIGGER test_signal_barrier`)
				check(t, err)
				runID = replay("", RunQueued, 0)
			} else {
				runID = runs[0].ID
			}
			check(t, s.Start(t.Context()))
			eventually(t, "event Run success", func() bool { return readRun(t, s, runID).Status == RunSucceeded })
			jobs, err = s.queue.JobList(t.Context(), nil)
			check(t, err)
			if invocations.Load() != 1 || len(jobs.Jobs) != 1 || jobs.Jobs[0].State != rivertype.JobStateCompleted {
				t.Fatalf("redelivery: %d program invocations, dispatch jobs %+v", invocations.Load(), jobs.Jobs)
			}
			if point == "before-ack" {
				_, err := s.queue.JobDelete(t.Context(), jobs.Jobs[0].ID)
				check(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				check(t, s.Stop(ctx))
				check(t, s.Close())

				s = testOpen(t, path)
				replay(runID, RunSucceeded, 1)
				if jobs := dispatchJobs(t, s); len(jobs) != 0 {
					t.Fatalf("lost ACK replay recreated the deleted River job: %+v", jobs)
				}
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
		_, err := s.db.ExecContext(t.Context(), `CREATE TRIGGER test_signal_barrier AFTER INSERT ON execution_receipts
			WHEN EXISTS (SELECT 1 FROM execution_runs WHERE id = NEW.run_id)
			  AND EXISTS (SELECT 1 FROM river_job WHERE json_extract(args, '$.run_id') = NEW.run_id)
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

func startQueue(t *testing.T, queue *river.Client[*sql.Tx]) func() {
	t.Helper()
	check(t, queue.Start(t.Context()))
	stop := func() { stopQueue(t, queue) }
	t.Cleanup(stop)
	return stop
}

func stopQueue(t *testing.T, queue *river.Client[*sql.Tx]) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	check(t, queue.StopAndCancel(ctx))
}

func dispatchJobs(t *testing.T, s *Service) []*rivertype.JobRow {
	t.Helper()
	jobs, err := s.queue.JobList(t.Context(), nil)
	check(t, err)
	return jobs.Jobs
}

func waitForJob(t *testing.T, s *Service, id int64, state rivertype.JobState) *rivertype.JobRow {
	t.Helper()
	var job *rivertype.JobRow
	eventually(t, fmt.Sprintf("River job %d in state %s", id, state), func() bool {
		var err error
		job, err = s.queue.JobGet(t.Context(), id)
		check(t, err)
		return job.State == state
	})
	return job
}

func TestDiscardedDispatchRecoversAfterReopen(t *testing.T) {
	for _, budget := range []int{1, 2} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "discarded.sqlite")
			s := testOpen(t, path)
			base := *fixedClock(s)
			spec := spec()
			spec.Schedule.Kind, spec.MaxFailures = ScheduleImmediate, budget
			task := makeTask(t, s, "task", spec)
			jobs := dispatchJobs(t, s)
			if len(jobs) != 1 {
				t.Fatalf("immediate task inserted %d dispatch jobs; want one", len(jobs))
			}
			id := jobs[0].ID
			_, err := s.db.ExecContext(t.Context(), `CREATE TRIGGER fail_completion BEFORE UPDATE OF state ON river_job
				WHEN NEW.state = 'completed' BEGIN SELECT RAISE(ABORT, 'forced completion error'); END`)
			check(t, err)
			stop := startQueue(t, s.queue)
			job := waitForJob(t, s, id, rivertype.JobStateDiscarded)
			if job.Attempt != 1 || len(job.Errors) != 1 || !strings.Contains(job.Errors[0].Error, "forced completion error") {
				t.Fatalf("completion fault did not exhaust the actual River job: %+v", job)
			}
			in, err := s.claim(t.Context())
			check(t, err)
			if in.Attempt.ID != "" || readRun(t, s, task.InitialRunID).Status != RunQueued {
				t.Fatal("failed River completion exposed an uncommitted dispatch")
			}
			stop()
			_, err = s.queue.JobDelete(t.Context(), id)
			check(t, err)
			_, err = s.db.ExecContext(t.Context(), `DROP TRIGGER fail_completion`)
			check(t, err)
			check(t, s.Close())

			s = testOpen(t, path)
			*fixedClock(s) = base.Add(s.config.DispatchTimeout)
			if reopened := dispatchJobs(t, s); len(reopened) != 0 {
				t.Fatalf("deleted job unexpectedly survived reopen: %+v", reopened)
			}
			check(t, s.Start(t.Context()))
			wantStatus, wantAttempts := RunFailed, 0
			if budget > 1 {
				wantStatus, wantAttempts = RunSucceeded, 1
			}
			eventually(t, "Run recovery without the original River job", func() bool {
				return readRun(t, s, task.InitialRunID).Status == wantStatus
			})
			run := readRun(t, s, task.InitialRunID)
			if run.Failures != 1 || run.AttemptCount != wantAttempts {
				t.Fatalf("recovered Run = %+v; want one dispatch failure, %d attempts", run, wantAttempts)
			}
		})
	}
}

func TestStaleDispatchCannotReleaseReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stale-dispatch.sqlite")
	s := testOpen(t, path)
	now := fixedClock(s)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", nil)
	entered, resume, returned := make(chan int64, 1), make(chan struct{}), make(chan struct{}, 1)
	workers := river.NewWorkers()
	river.AddWorker(workers, &dispatchWorker{service: s})
	queue, err := river.NewClient(s.queue.Driver(), &river.Config{
		Queues:  map[string]river.QueueConfig{dispatchQueue: {MaxWorkers: 1}},
		Workers: workers, PollOnly: true, LeaderElectionDisabled: true,
		Middleware: []rivertype.Middleware{river.WorkerMiddlewareFunc(func(ctx context.Context, job *rivertype.JobRow, work func(context.Context) error) error {
			entered <- job.ID
			select {
			case <-resume:
				err := work(ctx)
				returned <- struct{}{}
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})},
	})
	check(t, err)
	stop := startQueue(t, queue)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var old int64
	select {
	case old = <-entered:
	case <-ctx.Done():
		t.Fatalf("old River worker never entered: %v", ctx.Err())
	}
	// Age the running River attempt without fabricating its disposition.
	_, err = s.db.ExecContext(t.Context(), `UPDATE river_job SET attempted_at = '2000-01-01T00:00:00.000000Z' WHERE id = ?`, old)
	check(t, err)
	rescuer, err := river.NewClient(s.queue.Driver(), &river.Config{
		Queues:  map[string]river.QueueConfig{"rescue_test": {MaxWorkers: 1}},
		Workers: workers, PollOnly: true, TestOnly: true,
	})
	check(t, err)
	stopRescuer := startQueue(t, rescuer)
	discarded := waitForJob(t, s, old, rivertype.JobStateDiscarded)
	if discarded.Attempt != 1 || discarded.MaxAttempts != 1 || discarded.FinalizedAt == nil ||
		len(discarded.Errors) == 0 || !strings.Contains(discarded.Errors[0].Error, "JobRescuer") {
		t.Fatalf("River did not discard the exhausted attempt through rescue: %+v", discarded)
	}
	stopRescuer()
	*now = now.Add(s.config.DispatchTimeout)
	check(t, s.reconcile(t.Context()))
	jobs := dispatchJobs(t, s)
	if len(jobs) != 2 {
		t.Fatalf("expired dispatch did not get a replacement: %d jobs", len(jobs))
	}
	replacement := max(jobs[0].ID, jobs[1].ID)
	if replacement == old {
		t.Fatalf("no replacement after the running job %d expired", old)
	}
	// Keep the replacement unfetchable until the real old worker reports completion.
	_, err = s.db.ExecContext(t.Context(), `UPDATE river_job SET state = 'pending' WHERE id = ?`, replacement)
	check(t, err)
	close(resume)
	select {
	case <-returned:
	case <-ctx.Done():
		t.Fatalf("old River worker did not return after rescue: %v", ctx.Err())
	}
	stop()
	check(t, s.Close())

	s = testOpen(t, path)
	*fixedClock(s) = *now
	reopened, err := s.queue.JobGet(t.Context(), old)
	check(t, err)
	if reopened.State != rivertype.JobStateDiscarded {
		t.Fatalf("old dispatch was not terminal after reopen: %+v", reopened)
	}
	in, err := s.claim(t.Context())
	check(t, err)
	if in.Attempt.ID != "" {
		t.Fatalf("stale River result released the replacement: %+v", in.Attempt)
	}
	_, err = s.queue.JobRetry(t.Context(), replacement)
	check(t, err)
	stop = startQueue(t, s.queue)
	waitForJob(t, s, replacement, rivertype.JobStateCompleted)
	stop()
	if got := readRun(t, s, run.ID); got.Status != RunQueued || got.AttemptCount != 0 {
		t.Fatalf("River handoff should not start a domain attempt: %+v", got)
	}
	check(t, s.Close())

	s = testOpen(t, path)
	*fixedClock(s) = *now
	check(t, s.Start(t.Context()))
	eventually(t, "completion from the replacement dispatch", func() bool { return readRun(t, s, run.ID).Status == RunSucceeded })
	if got := readRun(t, s, run.ID); got.Failures != 1 || got.AttemptCount != 1 {
		t.Fatalf("replacement Run = %+v; want one failure and one attempt", got)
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

func TestOrphanedLeaseWakesBeforePollAndSettlesRunDeadline(t *testing.T) {
	for _, kind := range []string{"attempt", "dispatch"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const lease = 10 * time.Second
				path := filepath.Join(t.TempDir(), "orphan.sqlite")
				s := testOpen(t, path, func(cfg *Config) { cfg.DispatchTimeout = lease })
				taskSpec := spec()
				taskSpec.AttemptTimeout = lease
				taskSpec.RetryDelay = taskSpec.RunTimeout // No retry can fit before the final deadline.
				task := makeTask(t, s, "task", taskSpec)
				run := makeRun(t, s, task, "run", nil)
				runs := []Run{run}
				leaseEnd := run.ReadyAt.Add(lease)
				wantBefore, wantAttempts := RunQueued, 0
				if kind == "attempt" {
					active := claimRun(t, s, run.ID)
					leaseEnd = active.Attempt.Deadline
					wantBefore, wantAttempts = RunRunning, 1
				} else {
					// One expiry pass can settle only 32 Runs.
					for i := range 32 {
						runs = append(runs, makeRun(t, s, task, fmt.Sprintf("backlog-%d", i), nil))
					}
				}
				// Nothing in River can wake the reopened service for this Run.
				for _, job := range dispatchJobs(t, s) {
					_, err := s.queue.JobDelete(t.Context(), job.ID)
					check(t, err)
				}
				check(t, s.Close())

				s = testOpen(t, path, func(cfg *Config) { cfg.PollInterval = time.Hour })
				check(t, s.Start(t.Context()))
				synctest.Wait()
				if got := readRun(t, s, run.ID); !time.Now().Before(leaseEnd) || got.Status != wantBefore || got.Failures != 0 {
					t.Fatalf("startup did not preserve the live %s lease: %+v", kind, got)
				}

				time.Sleep(time.Until(leaseEnd))
				synctest.Wait()
				for _, run := range runs {
					if got := readRun(t, s, run.ID); got.Status != RunQueued || got.Failures != 1 || got.AttemptCount != wantAttempts ||
						!got.ReadyAt.Equal(run.Deadline) || !got.Deadline.Equal(run.Deadline) {
						t.Fatalf("lease expiry did not leave a deadline-only Run: %+v", got)
					}
				}
				attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
				check(t, err)
				if len(attempts) != wantAttempts || (kind == "attempt" && (attempts[0].Status != AttemptExpired || !attempts[0].FinishedAt.Equal(leaseEnd))) {
					t.Fatalf("lease expiry produced unexpected attempt history: %+v", attempts)
				}

				time.Sleep(time.Until(run.Deadline))
				synctest.Wait()
				for _, run := range runs {
					if got := readRun(t, s, run.ID); got.Status != RunDeadlineExceeded || got.Failures != 1 || got.AttemptCount != wantAttempts ||
						!got.FinishedAt.Equal(run.Deadline) {
						t.Fatalf("Run did not settle at its final deadline: %+v", got)
					}
				}
			})
		})
	}
}

func TestFailedReconcileDoesNotMaskFutureRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const dispatchLease = 2 * time.Second
		path := filepath.Join(t.TempDir(), "failed-reconcile.sqlite")
		s := testOpen(t, path, func(cfg *Config) { cfg.DispatchTimeout = dispatchLease })
		taskSpec := spec()
		taskSpec.RetryDelay = 10 * time.Second
		task := makeTask(t, s, "task", taskSpec)
		poisoned := makeRun(t, s, task, "poisoned", nil)
		healthy := makeRun(t, s, task, "healthy", nil)
		check(t, s.finishProgram(t.Context(), claimRun(t, s, healthy.ID), Outcome{ExitCode: 1}, nil))
		release(t, t.Context(), s, healthy.ID)
		retry := readRun(t, s, healthy.ID)
		for _, job := range dispatchJobs(t, s) {
			_, err := s.queue.JobDelete(t.Context(), job.ID)
			check(t, err)
		}
		_, err := s.db.ExecContext(t.Context(), `CREATE TRIGGER fail_dispatch_expiry BEFORE UPDATE OF failures ON execution_runs
			WHEN OLD.dispatch_until <> 0 BEGIN SELECT RAISE(ABORT, 'forced expiry error'); END`)
		check(t, err)
		check(t, s.Close())

		time.Sleep(dispatchLease)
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
		if got := readRun(t, s, poisoned.ID); got.Status != RunQueued || got.Failures != 0 {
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
	check(t, s.reconcile(t.Context()))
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
	release(t, ctx, a, first.ID)

	lock, err := a.db.BeginTx(ctx, nil)
	check(t, err)
	defer func() { _ = lock.Rollback() }()
	_, err = b.StartRun(ctx, testOwner, task.ID, "second", nil)
	var sqliteErr *sqlite.Error
	if !errors.As(err, &sqliteErr) || sqliteErr.Code() != sqlite3.SQLITE_BUSY {
		t.Fatalf("contending writer error = %v; want SQLITE_BUSY while the other transaction owns the file", err)
	}
	check(t, lock.Rollback())
	second := makeRun(t, b, task, "second", nil)
	release(t, ctx, b, second.ID)

	type claim struct {
		in  AttemptInput
		err error
	}
	start, claims := make(chan struct{}), make(chan claim, 2)
	for _, svc := range []*Service{a, b} {
		go func() {
			<-start
			in, err := svc.claim(ctx)
			claims <- claim{in.AttemptInput, err}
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
				active = result.in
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
	next, err := a.claim(ctx)
	check(t, err)
	if next.Attempt.ID == "" || next.Run.ID == active.Run.ID {
		t.Fatalf("cancellation did not release capacity to the other Run: %+v", next)
	}
}

func TestRiverSchemaUpgradePreservesPendingDispatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "prior-queue-schema.sqlite")
	s := testOpen(t, path)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", nil)
	jobs := dispatchJobs(t, s)
	if len(jobs) != 1 {
		t.Fatalf("before upgrade fixture has %d jobs; want one dispatch", len(jobs))
	}
	migrator, err := rivermigrate.New(riversqlite.New(s.db), nil)
	check(t, err)
	_, err = migrator.Migrate(t.Context(), rivermigrate.DirectionDown, nil)
	check(t, err)
	old, err := migrator.Validate(t.Context(), nil)
	check(t, err)
	if old.OK {
		t.Fatal("fixture did not reach the previous River schema")
	}
	check(t, s.Close())

	s = testOpen(t, path)
	check(t, s.Start(t.Context()))
	waitForJob(t, s, jobs[0].ID, rivertype.JobStateCompleted)
	eventually(t, "Run from the previous River schema", func() bool { return readRun(t, s, run.ID).Status == RunSucceeded })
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
		jobs := dispatchJobs(t, s)
		if len(jobs) != 1 {
			t.Fatalf("one-shot did not create a single River handoff: %+v", jobs)
		}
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
		waitForJob(t, s, jobs[0].ID, rivertype.JobStateCompleted)
		if !time.Now().Before(due) {
			t.Fatal("River handoff did not complete before the short Run window opened")
		}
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
