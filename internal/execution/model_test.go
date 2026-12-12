package execution

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

const (
	modelRunLimit     = 23
	modelAttemptLimit = 5
	modelCapacity     = 2
	modelRunCount     = 3
)

type modelExit struct {
	code     int
	observed bool
}

func (want modelExit) check(t *rapid.T, subject string, got *int) {
	t.Helper()
	switch {
	case got == nil && want.observed:
		t.Logf("%s exit code is absent; want %d", subject, want.code)
		t.Fatal("observed exit code is missing")
	case got != nil && !want.observed:
		t.Logf("%s exit code is %d; want no observed exit", subject, *got)
		t.Fatal("unobserved exit code is present")
	case got != nil && *got != want.code:
		t.Logf("%s exit code is %d; want %d", subject, *got, want.code)
		t.Fatal("exit code differs from model")
	}
}

type attemptOracle struct {
	input                       AttemptInput // only used to address subsequent operations
	status                      AttemptStatus
	started, deadline, finished int
	waitKey                     string
	buffered                    string
	exit                        modelExit
}

type runOracle struct {
	id, key, input  string
	status          RunStatus
	ready, finished int
	failures        int
	attempts        []attemptOracle
	exit            modelExit
	checkpoint      string
	waitKey, signal string
}

func (r *runOracle) lastAttempt() *attemptOracle {
	return &r.attempts[len(r.attempts)-1]
}

func (r *runOracle) unfinished() bool {
	return r.status == RunQueued || r.status == RunRunning || r.status == RunWaiting
}

func (r *runOracle) listeningKey() string {
	switch r.status {
	case RunRunning:
		return r.lastAttempt().waitKey
	case RunWaiting:
		return r.waitKey
	default:
		return ""
	}
}

func (r *runOracle) wake(now int, payload string) {
	r.status, r.ready, r.signal = RunQueued, now, payload
}

type wakeReceiptOracle struct {
	run                   int
	message, key, payload string
}

type executionOracle struct {
	now, budget, retryDelay int
	runs                    [modelRunCount]runOracle
	receipts                []wakeReceiptOracle
	deliveries              int
}

func (m *executionOracle) fail(r *runOracle) {
	r.failures++
	if r.failures == m.budget {
		r.status, r.finished = RunFailed, m.now
	} else {
		r.status, r.ready = RunQueued, min(m.now+m.retryDelay, modelRunLimit)
	}
}

func (m *executionOracle) reconcile() {
	for i := range m.runs {
		r := &m.runs[i]
		if !r.unfinished() {
			continue
		}
		if m.now >= modelRunLimit {
			if r.status == RunRunning {
				a := r.lastAttempt()
				a.status, a.finished = AttemptExpired, m.now
			}
			r.status, r.finished, r.exit = RunDeadlineExceeded, m.now, modelExit{}
		} else if r.status == RunRunning && r.lastAttempt().deadline <= m.now {
			a := r.lastAttempt()
			a.status, a.finished = AttemptExpired, m.now
			m.fail(r)
		}
	}
}

func modelTime(seconds int) time.Time {
	return time.Date(2025, 7, 1, 12, 0, 0, 0, time.UTC).Add(time.Duration(seconds) * time.Second)
}

func checkModelError(t *rapid.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Logf("error = %v; want %v", got, want)
		t.Fatal("operation returned an unexpected error")
	}
}

func openModelService(t *rapid.T, path string) *Service {
	s, err := openServiceForTest(t.Context(), path, Config{
		Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil })})
	checkModelError(t, err, nil)
	return s
}

func TestExecutionModel(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx := rt.Context()
		m := executionOracle{
			budget:     rapid.IntRange(1, 4).Draw(rt, "failure budget"),
			retryDelay: rapid.IntRange(0, 4).Draw(rt, "retry delay"),
		}
		s := openModelService(rt, filepath.Join(t.TempDir(), "rapid.sqlite"))
		defer func() { checkModelError(rt, s.Close(), nil) }()
		s.config.MaxConcurrent = modelCapacity
		s.setTestClock(func() time.Time { return modelTime(m.now) })
		spec := signalSpec()
		spec.RunTimeout, spec.AttemptTimeout = modelRunLimit*time.Second, modelAttemptLimit*time.Second
		spec.MaxFailures, spec.RetryDelay = m.budget, time.Duration(m.retryDelay)*time.Second
		task, err := s.CreateTask(ctx, testOwner, "task", spec)
		checkModelError(rt, err, nil)
		// Pin fixture IDs, inserting them in reverse ID order so the
		// tied claim always distinguishes ID order from insertion order.
		db := s.store.(*testSQLStore).db
		for i := len(m.runs) - 1; i >= 0; i-- {
			r := &m.runs[i]
			r.key, r.input = fmt.Sprintf("run-%d", i), fmt.Sprintf("input-%d", i)
			r.status = RunQueued
			run, err := s.StartRun(ctx, testOwner, task.ID, r.key, []byte(r.input))
			checkModelError(rt, err, nil)
			r.id = run.ID
			r.checkRun(rt, task, run)
			r.id = r.key
			_, err = db.ExecContext(ctx, `UPDATE execution_runs SET id = ? WHERE id = ?`, r.id, run.ID)
			checkModelError(rt, err, nil)
		}
		m.checkState(rt, s, task)

		for step, n := 0, rapid.IntRange(1, 45).Draw(rt, "steps"); step < n; step++ {
			action := rapid.SampledFrom(m.actions()).Draw(rt, "action")
			rt.Logf("step %d at %ds: %s (Run slot %d)", step, m.now, action.name, action.run)
			m.apply(rt, s, task, step, action)
			m.checkState(rt, s, task)
		}
	})
}

func TestExecutionModelReclaimsBufferedWait(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		ctx, owner := rt.Context(), testOwner
		key := rapid.StringMatching(`[a-z]{1,16}`).Draw(rt, "wait key")
		payload := rapid.String().Draw(rt, "first payload")
		wakes := rapid.IntRange(1, 4).Draw(rt, "wake count")
		delay := rapid.IntRange(0, 4).Draw(rt, "retry delay")
		s := openModelService(rt, filepath.Join(t.TempDir(), "reclaim.sqlite"))
		defer func() { checkModelError(rt, s.Close(), nil) }()
		m := executionOracle{retryDelay: delay}
		s.setTestClock(func() time.Time { return modelTime(m.now) })
		spec := signalSpec()
		spec.RunTimeout, spec.AttemptTimeout = modelRunLimit*time.Second, modelAttemptLimit*time.Second
		spec.RetryDelay = time.Duration(delay) * time.Second
		task, err := s.CreateTask(ctx, owner, "task", spec)
		checkModelError(rt, err, nil)
		run, err := s.StartRun(ctx, owner, task.ID, "run", nil)
		checkModelError(rt, err, nil)
		m.budget = spec.MaxFailures
		r := &m.runs[0]
		*r = runOracle{id: run.ID, key: "run", status: RunQueued}
		m.claim(rt, s, task)
		rt.Log("checkpoint and prepare the correlation before accepting wakes")
		r.checkpoint = key
		first := r.lastAttempt().input.Attempt.ID
		checkModelError(rt, s.CheckpointAttempt(ctx, owner, r.id, first, []byte(key)), nil)
		r.lastAttempt().waitKey = key
		checkModelError(rt, s.PrepareWait(ctx, owner, r.id, first, key), nil)
		receipt := wakeReceiptOracle{key: key, message: "first", payload: payload}
		m.deliver(rt, s, task, receipt, nil)
		for i := 1; i < wakes; i++ {
			m.deliver(rt, s, task, wakeReceiptOracle{key: key, message: fmt.Sprintf("wake-%d", i), payload: payload + " later"}, nil)
		}

		rt.Log("expire the first lease and reclaim its unparked correlation")
		m.now = modelAttemptLimit
		m.reconcile()
		checkModelError(rt, s.store.Reconcile(ctx, time.Time{}), nil)
		m.now += delay
		m.claim(rt, s, task)
		replacement := r.lastAttempt().input.Attempt.ID
		checkModelError(rt, s.PrepareWait(ctx, owner, r.id, replacement, key), nil)
		checkModelError(rt, s.PrepareWait(ctx, owner, r.id, first, key), ErrStaleAttempt)
		checkModelError(rt, s.ParkAttempt(ctx, owner, r.id, first, key), ErrStaleAttempt)
		checkModelError(rt, s.CheckpointAttempt(ctx, owner, r.id, first, []byte("stale")), ErrStaleAttempt)

		rt.Log("park, resume with the first wake, and reject correlation reuse")
		checkModelError(rt, s.ParkAttempt(ctx, owner, r.id, replacement, key), nil)
		r.lastAttempt().status, r.lastAttempt().finished = AttemptWaiting, m.now
		r.waitKey = key
		r.wake(m.now, payload)
		m.claim(rt, s, task)
		checkModelError(rt, s.PrepareWait(ctx, owner, r.id, r.lastAttempt().input.Attempt.ID, key), ErrConflict)
		m.deliver(rt, s, task, receipt, nil)
		got, err := s.GetRun(ctx, owner, r.id)
		checkModelError(rt, err, nil)
		r.checkRun(rt, task, got)
	})
}

type executionModelAction struct {
	name       string
	run, other int
}

func (m *executionOracle) actions() []executionModelAction {
	actions := []executionModelAction{{name: "advance"}, {name: "claim"}, {name: "claim"}}
	if len(m.receipts) != 0 {
		actions = append(actions, executionModelAction{name: "repeat receipt"})
	}
	for i := range m.runs {
		r := &m.runs[i]
		add := func(name string) {
			actions = append(actions, executionModelAction{name: name, run: i})
		}
		add("replay start")
		add("cancel")
		switch r.status {
		case RunRunning:
			add("checkpoint")
			add("finish")
			add("fail")
			add("expire lease")
			if r.listeningKey() == "" {
				add("prepare")
			} else {
				add("park")
				add("buffer wake")
			}
		case RunWaiting:
			add("wake")
			for j := range m.runs {
				if i != j && m.runs[j].listeningKey() != r.waitKey {
					actions = append(actions, executionModelAction{name: "misdirect wake", run: i, other: j})
				}
			}
		}
		if r.staleCount() > 0 {
			add("stale attempt")
		}
		if len(r.attempts) > 0 {
			if key := r.lastAttempt().waitKey; key != "" && key != r.listeningKey() {
				add("late wake")
			}
		}
	}
	return actions
}

func (r *runOracle) staleCount() int {
	if r.status == RunRunning {
		return len(r.attempts) - 1
	}
	return len(r.attempts)
}

func (m *executionOracle) apply(t *rapid.T, s *Service, task Task, step int, action executionModelAction) {
	ctx := t.Context()
	r := &m.runs[action.run]
	switch action.name {
	case "advance":
		m.now += rapid.IntRange(1, 7).Draw(t, "seconds")
		m.reconcile()
		checkModelError(t, s.store.Reconcile(ctx, time.Time{}), nil)
	case "expire lease":
		m.now = r.lastAttempt().deadline
		// A lease must fence writes at its deadline, even before a poll
		// updates the stored status or lets a retry claim the Run.
		m.rejectAttempt(t, s, task, r, r.lastAttempt())
		m.reconcile()
		checkModelError(t, s.store.Reconcile(ctx, time.Time{}), nil)
	case "replay start":
		got, err := s.StartRun(ctx, testOwner, task.ID, r.key, []byte(r.input))
		checkModelError(t, err, nil)
		r.checkRun(t, task, got)
	case "claim":
		m.claim(t, s, task)
	case "checkpoint":
		r.checkpoint = fmt.Sprintf("checkpoint-%d", step)
		checkModelError(t, s.CheckpointAttempt(ctx, testOwner, r.id, r.lastAttempt().input.Attempt.ID, []byte(r.checkpoint)), nil)
	case "prepare":
		a := r.lastAttempt()
		// The mixed-action history uses a fresh key on each Attempt.
		a.waitKey = fmt.Sprintf("wait-%d", len(r.attempts))
		checkModelError(t, s.PrepareWait(ctx, testOwner, r.id, a.input.Attempt.ID, a.waitKey), nil)
	case "buffer wake":
		a := r.lastAttempt()
		receipt := m.recordWake(t, s, task, step, action.run, a.waitKey)
		if a.buffered == "" {
			a.buffered = receipt.payload
		}
	case "park":
		a := r.lastAttempt()
		checkModelError(t, s.ParkAttempt(ctx, testOwner, r.id, a.input.Attempt.ID, a.waitKey), nil)
		a.status, a.finished = AttemptWaiting, m.now
		r.status, r.waitKey, r.signal = RunWaiting, a.waitKey, ""
		if a.buffered != "" {
			r.wake(m.now, a.buffered)
		}
	case "wake", "misdirect wake":
		if action.name == "misdirect wake" {
			wrong := m.newReceipt(step, action.other, r.waitKey)
			t.Logf("trying wait %q on wrong Run slot %d", wrong.key, wrong.run)
			m.deliver(t, s, task, wrong, ErrInvalidSignal)
			m.checkState(t, s, task)
		}
		receipt := m.recordWake(t, s, task, step, action.run, r.waitKey)
		r.wake(m.now, receipt.payload)
	case "late wake":
		m.deliver(t, s, task, m.newReceipt(step, action.run, r.lastAttempt().waitKey), ErrInvalidSignal)
	case "repeat receipt":
		m.repeatReceipt(t, s, task)
	case "finish", "fail":
		code := 0
		if action.name == "fail" {
			code = rapid.IntRange(1, 255).Draw(t, "exit code")
		}
		a := r.lastAttempt()
		checkModelError(t, s.finishProgram(ctx, a.input, Outcome{ExitCode: code}, nil), nil)
		r.exit = modelExit{code: code, observed: true}
		a.exit, a.finished = r.exit, m.now
		if code == 0 {
			a.status = AttemptSucceeded
			r.status, r.finished = RunSucceeded, m.now
		} else {
			a.status = AttemptFailed
			m.fail(r)
		}
	case "cancel":
		got, err := s.CancelRun(ctx, testOwner, r.id)
		checkModelError(t, err, nil)
		if r.unfinished() {
			if r.status == RunRunning {
				a := r.lastAttempt()
				a.status, a.finished = AttemptCanceled, m.now
			}
			r.status, r.finished, r.exit = RunCanceled, m.now, modelExit{}
		}
		r.checkRun(t, task, got)
	case "stale attempt":
		a := &r.attempts[rapid.IntRange(0, r.staleCount()-1).Draw(t, "old attempt")]
		m.rejectAttempt(t, s, task, r, a)
	}
}

func (m *executionOracle) claim(t *rapid.T, s *Service, task Task) {
	active, next := 0, -1
	for i := range m.runs {
		r := &m.runs[i]
		if r.status == RunRunning {
			active++
		}
		if r.status == RunQueued && m.now < modelRunLimit && r.ready <= m.now &&
			(next == -1 || r.ready < m.runs[next].ready) {
			next = i
		}
	}
	got, err := s.claim(t.Context(), time.Time{})
	checkModelError(t, err, nil)
	if next == -1 || active == modelCapacity {
		if got.Attempt.ID != "" || got.Run.ID != "" {
			t.Logf("claim with %d active Attempts and eligible slot %d: %+v", active, next, got)
			t.Fatal("claim returned a Run without an eligible slot")
		}
		return
	}
	r := &m.runs[next]
	if got.Attempt.ID == "" || got.Run.ID != r.id {
		t.Logf("claim = %+v; want an Attempt for Run slot %d (%q)", got, next, r.id)
		t.Fatal("claim did not return an Attempt for the first eligible Run")
	}
	for i := range m.runs {
		for j := range m.runs[i].attempts {
			prior := &m.runs[i].attempts[j]
			if prior.input.Attempt.ID == got.Attempt.ID {
				t.Logf("claim for Run slot %d reused Attempt %q from Run slot %d", next, got.Attempt.ID, i)
				t.Fatal("claim reused an Attempt ID")
			}
		}
	}
	r.attempts = append(r.attempts, attemptOracle{
		input: got.AttemptInput, status: AttemptRunning, started: m.now, deadline: min(m.now+modelAttemptLimit, modelRunLimit),
	})
	r.status, r.exit = RunRunning, modelExit{}
	r.checkRun(t, task, got.Run)
	r.checkAttempt(t, len(r.attempts)-1, got.Attempt)
}

func (m *executionOracle) rejectAttempt(t *rapid.T, s *Service, task Task, r *runOracle, a *attemptOracle) {
	ctx := t.Context()
	t.Logf("checking stale writes from Attempt %d while Run is %s", a.input.Attempt.Number, r.status)
	checkModelError(t, s.CheckpointAttempt(ctx, testOwner, r.id, a.input.Attempt.ID, []byte("stale checkpoint")), ErrStaleAttempt)
	m.checkState(t, s, task)
	checkModelError(t, s.finishProgram(ctx, a.input, Outcome{Checkpoint: []byte("stale completion")}, nil), ErrStaleAttempt)
	m.checkState(t, s, task)
}

func (m *executionOracle) newReceipt(step, run int, key string) wakeReceiptOracle {
	return wakeReceiptOracle{
		run: run, key: key,
		message: fmt.Sprintf("message-%d-%d", step, len(m.receipts)),
		payload: fmt.Sprintf("payload-%d-%d", step, len(m.receipts)),
	}
}

func (m *executionOracle) deliver(t *rapid.T, s *Service, task Task, receipt wakeReceiptOracle, wantErr error) {
	delivery := event(task, receipt.message)
	m.deliveries++
	delivery.Token = fmt.Sprintf("lease-%d", m.deliveries)
	runID := m.runs[receipt.run].id
	got, err := s.acceptSignal(t.Context(), task, delivery, Signal{RunID: runID, WaitKey: receipt.key, Payload: []byte(receipt.payload)})
	checkModelError(t, err, wantErr)
	if wantErr == nil && got != runID {
		t.Logf("message %q resolved to %q; want Run slot %d (%q)", receipt.message, got, receipt.run, runID)
		t.Fatal("receipt did not resolve to the intended Run")
	}
}

func (m *executionOracle) recordWake(t *rapid.T, s *Service, task Task, step, run int, key string) wakeReceiptOracle {
	receipt := m.newReceipt(step, run, key)
	m.deliver(t, s, task, receipt, nil)
	m.receipts = append(m.receipts, receipt)
	return receipt
}

func (m *executionOracle) repeatReceipt(t *rapid.T, s *Service, task Task) {
	receipt := rapid.SampledFrom(m.receipts).Draw(t, "prior receipt")
	t.Logf("repeating message %q from Run slot %d", receipt.message, receipt.run)
	wantErr := ErrInvalidSignal
	switch rapid.SampledFrom([]string{"exact", "changed payload", "changed Run", "changed key"}).Draw(t, "receipt variant") {
	case "exact":
		wantErr = nil
	case "changed payload":
		receipt.payload += "-different"
	case "changed Run":
		receipt.run = (receipt.run + rapid.IntRange(1, modelRunCount-1).Draw(t, "other Run offset")) % modelRunCount
	case "changed key":
		receipt.key += "-different"
	}
	m.deliver(t, s, task, receipt, wantErr)
}

func (m *executionOracle) checkState(t *rapid.T, s *Service, task Task) {
	t.Helper()
	ctx := t.Context()
	runs, err := s.ListRuns(ctx, testOwner, task.ID)
	checkModelError(t, err, nil)
	if len(runs) != len(m.runs) {
		t.Logf("task has %d Runs; want %d", len(runs), len(m.runs))
		t.Fatal("wrong Run count in task history")
	}
	for i := range m.runs {
		r := &m.runs[i]
		if !slices.ContainsFunc(runs, func(got Run) bool { return got.ID == r.id }) {
			t.Logf("Run slot %d (%q) is missing from %+v", i, r.id, runs)
			t.Fatal("expected Run missing from task history")
		}
		got, err := s.GetRun(ctx, testOwner, r.id)
		checkModelError(t, err, nil)
		r.checkRun(t, task, got)
		attempts, err := s.ListAttempts(ctx, testOwner, r.id)
		checkModelError(t, err, nil)
		if len(attempts) != len(r.attempts) {
			t.Logf("Run slot %d has %d Attempts; want %d", i, len(attempts), len(r.attempts))
			t.Fatal("wrong Attempt count in Run history")
		}
		for j, got := range attempts {
			r.checkAttempt(t, j, got)
		}
	}
}

func (r *runOracle) checkRun(t *rapid.T, task Task, got Run) {
	t.Helper()
	var active, stop string
	if r.status == RunRunning {
		active = r.lastAttempt().input.Attempt.ID
	}
	if r.status == RunCanceled && len(r.attempts) > 0 && r.lastAttempt().status == AttemptCanceled {
		stop = "unconfirmed" // the runner cannot stop a launched process
	}
	var finished time.Time
	if !r.unfinished() {
		finished = modelTime(r.finished)
	}
	if got.ID == "" || got.ID != r.id || got.TaskID != task.ID || got.Owner != testOwner || got.Status != r.status ||
		got.ActiveAttemptID != active || got.Failures != r.failures || got.AttemptCount != len(r.attempts) || got.CommandStop != stop ||
		string(got.Input) != r.input || string(got.Checkpoint) != r.checkpoint || got.WaitKey != r.waitKey || string(got.Signal) != r.signal ||
		!got.CreatedAt.Equal(modelTime(0)) || !got.ReadyAt.Equal(modelTime(r.ready)) || !got.Deadline.Equal(modelTime(modelRunLimit)) ||
		!got.FinishedAt.Equal(finished) {
		t.Logf("%s:\ngot  %+v\nwant %+v (active %q, command stop %q)", r.key, got, r, active, stop)
		t.Fatal("Run differs from model")
	}
	r.exit.check(t, "Run", got.ExitCode)
}

func (r *runOracle) checkAttempt(t *rapid.T, index int, got Attempt) {
	t.Helper()
	want := &r.attempts[index]
	var finished time.Time
	if want.status != AttemptRunning {
		finished = modelTime(want.finished)
	}
	if got.ID != want.input.Attempt.ID || got.RunID != r.id || got.Number != index+1 || got.Status != want.status ||
		!got.StartedAt.Equal(modelTime(want.started)) || !got.Deadline.Equal(modelTime(want.deadline)) || !got.FinishedAt.Equal(finished) {
		t.Logf("%s Attempt %d:\ngot  %+v\nwant %s, started %ds, deadline %ds, finished %v",
			r.key, index+1, got, want.status, want.started, want.deadline, finished)
		t.Fatal("Attempt differs from model")
	}
	want.exit.check(t, "Attempt", got.ExitCode)
}
