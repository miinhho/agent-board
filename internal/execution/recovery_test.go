package execution

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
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
			killAtSignalMilestone(t, point, path, task.ID)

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
			delivery := crashDelivery(task)
			delivery.Token = "redelivered lease"
			var runID string
			inbox := &oneDelivery{delivery: delivery, ack: func(lease Lease) error {
				if lease != delivery.Lease {
					return fmt.Errorf("settled lease %+v, want %+v", lease, delivery.Lease)
				}
				visible, err := s.ListRuns(t.Context(), testOwner, task.ID)
				check(t, err)
				if len(visible) != 1 || visible[0].Status != RunQueued || (len(runs) == 1 && visible[0].ID != runs[0].ID) {
					return fmt.Errorf("redelivery has no single committed Run at ACK: %+v", visible)
				}
				runID = visible[0].ID
				return nil
			}}
			s.config.DecodeSignal = decodeEvent
			check(t, s.consumeInbox(t.Context(), inbox, task))
			if runID == "" {
				t.Fatal("redelivered signal was not acknowledged")
			}
			check(t, s.Start(t.Context()))
			eventually(t, "event Run success", func() bool { return readRun(t, s, runID).Status == RunSucceeded })
			jobs, err = s.queue.JobList(t.Context(), nil)
			check(t, err)
			if invocations.Load() != 1 || len(jobs.Jobs) != 1 || jobs.Jobs[0].State != rivertype.JobStateCompleted {
				t.Fatalf("redelivery: %d program invocations, dispatch jobs %+v", invocations.Load(), jobs.Jobs)
			}
		})
	}
}

func killAtSignalMilestone(t *testing.T, point, path, taskID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	executable, err := os.Executable()
	check(t, err)
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestExecutionCrashChild$")
	cmd.Env = append(os.Environ(), crashPointEnv+"="+point, "AGENT_BOARD_EXECUTION_DB="+path, "AGENT_BOARD_EXECUTION_TASK="+taskID)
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
	s := testOpen(t, os.Getenv("AGENT_BOARD_EXECUTION_DB"))
	task, err := s.GetTask(t.Context(), testOwner, os.Getenv("AGENT_BOARD_EXECUTION_TASK"))
	check(t, err)
	delivery := crashDelivery(task)
	barrier := func() error {
		if _, err := fmt.Fprintln(os.Stdout, point); err != nil {
			return err
		}
		var b [1]byte
		_, err := os.Stdin.Read(b[:])
		return fmt.Errorf("crash barrier returned instead of child being killed: %v", err)
	}
	switch point {
	case "before-commit":
		check(t, s.write(t.Context(), func(tx *sql.Tx) error {
			if _, err := s.recordSignal(t.Context(), tx, task, delivery.MessageID, Signal{Payload: delivery.Payload}); err != nil {
				return err
			}
			return barrier()
		}))
	case "before-ack":
		s.config.DecodeSignal = decodeEvent
		check(t, s.consumeInbox(t.Context(), &oneDelivery{delivery: delivery, ack: func(Lease) error { return barrier() }}, task))
	default:
		t.Fatalf("unrecognized crash milestone %q", point)
	}
	t.Fatalf("unreached crash milestone %q", point)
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
	entered, resume := make(chan int64, 1), make(chan struct{})
	workers := river.NewWorkers()
	river.AddWorker(workers, &dispatchWorker{service: s})
	queue, err := river.NewClient(s.queue.Driver(), &river.Config{
		Queues:  map[string]river.QueueConfig{dispatchQueue: {MaxWorkers: 1}},
		Workers: workers, PollOnly: true,
		Middleware: []rivertype.Middleware{river.WorkerMiddlewareFunc(func(ctx context.Context, job *rivertype.JobRow, work func(context.Context) error) error {
			entered <- job.ID
			select {
			case <-resume:
				return work(ctx)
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
	waitForJob(t, s, old, rivertype.JobStateCompleted)
	stop()
	check(t, s.Close())

	s = testOpen(t, path)
	*fixedClock(s) = *now
	in, err := s.claim(t.Context())
	check(t, err)
	if in.Attempt.ID != "" {
		t.Fatalf("stale River result released the replacement: %+v", in.Attempt)
	}
	_, err = s.queue.JobRetry(t.Context(), replacement)
	check(t, err)
	check(t, s.Start(t.Context()))
	eventually(t, "completion from the replacement dispatch", func() bool { return readRun(t, s, run.ID).Status == RunSucceeded })
	if got := readRun(t, s, run.ID); got.Failures != 1 || got.AttemptCount != 1 {
		t.Fatalf("replacement Run = %+v; want one failure and one attempt", got)
	}
}

func TestInterruptedAttemptResumesCheckpointAfterLeaseExpiry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "attempt.sqlite")
	saved := make(chan AttemptInput, 1)
	s := testOpen(t, path, func(cfg *Config) {
		cfg.Runner = programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
			if err := in.SaveCheckpoint(ctx, []byte("committed progress")); err != nil {
				return Outcome{}, err
			}
			saved <- in
			<-ctx.Done()
			return Outcome{ExitCode: 42}, nil
		})
	})
	base := *fixedClock(s)
	task := makeTask(t, s, "task", spec())
	run := makeRun(t, s, task, "run", []byte("original input"))
	check(t, s.Start(t.Context()))
	old := awaitAttempt(t, saved)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	check(t, s.Stop(ctx))
	check(t, s.Close())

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
	*now = base
	if reopened := readRun(t, s, run.ID); reopened.Status != RunRunning || reopened.ActiveAttemptID != old.Attempt.ID {
		t.Fatalf("shutdown incorrectly settled live attempt: %+v", reopened)
	}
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
	attempts, err := s.ListAttempts(t.Context(), testOwner, run.ID)
	check(t, err)
	if len(attempts) != 2 || attempts[0].Status != AttemptExpired || attempts[1].Status != AttemptSucceeded {
		t.Fatalf("attempt history after recovery = %+v", attempts)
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

func TestOneShotUsesPersistedRiverSchedule(t *testing.T) {
	path := filepath.Join(t.TempDir(), "one-shot.sqlite")
	s := testOpen(t, path)
	due := time.Now().UTC().Truncate(time.Second).Add(-time.Second)
	*fixedClock(s) = due.Add(-time.Second)
	once := spec()
	once.Schedule = Schedule{Kind: ScheduleOnce, At: due}
	task := makeTask(t, s, "once", once)
	jobs := dispatchJobs(t, s)
	if len(jobs) != 1 || jobs[0].State != rivertype.JobStateScheduled || !jobs[0].ScheduledAt.Equal(due) {
		t.Fatalf("one-shot dispatch not scheduled at %v: %+v", due, jobs)
	}
	if in, err := s.claim(t.Context()); err != nil || in.Attempt.ID != "" {
		t.Fatalf("claim before scheduled time = %+v, %v", in.Attempt, err)
	}
	check(t, s.Close())

	s = testOpen(t, path)
	check(t, s.Start(t.Context()))
	// Allow a full five-second River scheduler cycle plus startup staggering.
	eventuallyWithin(t, 8*time.Second, "one-shot Run after reopen", func() bool {
		return readRun(t, s, task.InitialRunID).Status == RunSucceeded
	})
	job, err := s.queue.JobGet(t.Context(), jobs[0].ID)
	check(t, err)
	if job.State != rivertype.JobStateCompleted {
		t.Fatalf("original one-shot job was not completed: %+v", job)
	}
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
