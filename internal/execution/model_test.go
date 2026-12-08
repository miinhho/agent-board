package execution

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"pgregory.net/rapid"
)

const (
	modelRunLimit     = 23
	modelAttemptLimit = 5
)

type runOracle struct {
	status           RunStatus
	now, ready       int
	leaseUntil       int
	finished         int
	failures, budget int
	retryDelay       int
	attempts         []AttemptStatus
	prepared         bool
	earlySignal      bool
	checkpoint       string
	waitKey, signal  string
}

func (m *runOracle) fail() {
	m.failures++
	if m.failures == m.budget {
		m.status, m.finished = RunFailed, m.now
		return
	}
	m.status, m.ready = RunQueued, min(m.now+m.retryDelay, modelRunLimit)
}

func (m *runOracle) expire() {
	switch m.status {
	case RunRunning, RunQueued, RunWaiting:
	default:
		return
	}
	if m.now >= modelRunLimit {
		if m.status == RunRunning {
			m.attempts[len(m.attempts)-1] = AttemptExpired
		}
		m.status, m.finished = RunDeadlineExceeded, m.now
	} else if m.status == RunRunning && m.now >= m.leaseUntil {
		m.attempts[len(m.attempts)-1] = AttemptExpired
		m.fail()
	}
}

func (m *runOracle) wake() {
	m.status, m.ready = RunQueued, m.now
	m.signal = "signal for " + m.waitKey
}

func openModelService(t *rapid.T, path string) *Service {
	s, err := Open(t.Context(), Config{Path: path,
		Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil })})
	check(t, err)
	return s
}

func TestExecutionModel(t *testing.T) {
	ctx := t.Context()
	rapid.Check(t, func(rt *rapid.T) {
		budget := rapid.IntRange(1, 4).Draw(rt, "failure budget")
		delay := rapid.IntRange(0, 4).Draw(rt, "retry delay")
		s := openModelService(rt, filepath.Join(t.TempDir(), "rapid.sqlite"))
		defer func() { check(rt, s.Close()) }()
		base := time.Date(2025, 7, 1, 12, 0, 0, 0, time.UTC)
		at := func(seconds int) time.Time { return base.Add(time.Duration(seconds) * time.Second) }
		m := runOracle{status: RunQueued, budget: budget, retryDelay: delay}
		s.setTestClock(func() time.Time { return at(m.now) })
		spec := signalSpec()
		spec.RunTimeout, spec.AttemptTimeout = modelRunLimit*time.Second, modelAttemptLimit*time.Second
		spec.MaxFailures, spec.RetryDelay = budget, time.Duration(delay)*time.Second
		task, err := s.CreateTask(ctx, testOwner, "task", spec)
		check(rt, err)
		run, err := s.StartRun(ctx, testOwner, task.ID, "run", []byte("original input"))
		check(rt, err)
		var attempts []AttemptInput
		var received []string // wait keys whose immutable message was accepted

		for step, n := 0, rapid.IntRange(12, 35).Draw(rt, "steps"); step < n; step++ {
			choices := []string{"advance", "replay", "claim"}
			if len(received) > 0 {
				choices = append(choices, "redeliver", "conflict")
			}
			switch m.status {
			case RunQueued:
				choices = append(choices, "cancel")
			case RunRunning:
				choices = append(choices, "checkpoint", "finish", "fail", "cancel")
				if m.prepared {
					choices = append(choices, "park", "park", "signal")
				} else {
					choices = append(choices, "prepare", "prepare")
				}
			case RunWaiting:
				choices = append(choices, "signal", "signal", "cancel")
			default:
				choices = append(choices, "cancel terminal")
				if m.prepared {
					choices = append(choices, "late signal")
				}
			}
			if len(attempts) > 0 && (m.status != RunRunning || len(attempts) > 1) {
				choices = append(choices, "stale")
			}
			id, key := "", fmt.Sprintf("wait-%d", len(attempts))
			if len(attempts) != 0 {
				id = attempts[len(attempts)-1].Attempt.ID
			}
			action := rapid.SampledFrom(choices).Draw(rt, "action")
			switch action {
			case "advance":
				m.now += rapid.IntRange(1, 7).Draw(rt, "seconds")
				m.expire()
				check(rt, s.store.Reconcile(ctx))
			case "replay":
				replay, err := s.StartRun(ctx, testOwner, task.ID, "run", []byte("original input"))
				check(rt, err)
				if replay.ID != run.ID {
					rt.Fatal("replay created a second Run")
				}
			case "claim":
				input, err := s.claim(ctx)
				check(rt, err)
				if m.status != RunQueued || m.now < m.ready || m.ready >= modelRunLimit {
					if input.Attempt.ID != "" {
						rt.Fatalf("claimed ineligible Run: status %s, tick %d, ready %d", m.status, m.now, m.ready)
					}
					break
				}
				m.leaseUntil = min(m.now+modelAttemptLimit, modelRunLimit)
				if input.Attempt.ID == "" || input.Run.ID != run.ID || !input.Attempt.Deadline.Equal(at(m.leaseUntil)) || !input.Attempt.StartedAt.Equal(at(m.now)) {
					rt.Logf("claim = %+v; want a live attempt until %v", input, at(m.leaseUntil))
					rt.Fatal("claim assigned the wrong Run or Attempt lifetime")
				}
				attempts = append(attempts, input.AttemptInput)
				m.attempts = append(m.attempts, AttemptRunning)
				m.status, m.prepared, m.earlySignal = RunRunning, false, false
			case "checkpoint":
				m.checkpoint = fmt.Sprintf("checkpoint-%d", step)
				check(rt, s.CheckpointAttempt(ctx, testOwner, run.ID, id, []byte(m.checkpoint)))
			case "prepare":
				check(rt, s.PrepareWait(ctx, testOwner, run.ID, id, key))
				m.prepared = true
			case "signal":
				msg := event(task, key)
				msg.Token = fmt.Sprintf("lease-for-step-%d", step)
				_, err := s.acceptSignal(ctx, task, msg, Signal{RunID: run.ID, WaitKey: key, Payload: []byte("signal for " + key)})
				check(rt, err)
				if !m.earlySignal {
					received = append(received, key)
				}
				if m.status == RunWaiting {
					m.wake()
				} else {
					m.earlySignal = true
				}
			case "redeliver", "conflict":
				prior := rapid.SampledFrom(received).Draw(rt, "accepted wait")
				msg := event(task, prior)
				msg.Token = fmt.Sprintf("redelivery-%d", step)
				signal := Signal{RunID: run.ID, WaitKey: prior, Payload: []byte("signal for " + prior)}
				if action == "conflict" {
					signal.Payload = []byte("different payload")
				}
				got, err := s.acceptSignal(ctx, task, msg, signal)
				if action == "conflict" {
					wantError(rt, err, ErrInvalidSignal)
				} else {
					check(rt, err)
					if got != run.ID {
						rt.Fatal("redelivery did not return the Run that accepted the message")
					}
				}
			case "park":
				check(rt, s.ParkAttempt(ctx, testOwner, run.ID, id, key))
				m.attempts[len(attempts)-1] = AttemptWaiting
				m.status, m.waitKey, m.signal = RunWaiting, key, ""
				if m.earlySignal {
					m.wake()
				}
			case "finish", "fail":
				code := 0
				if action == "fail" {
					code = 41
				}
				check(rt, s.finishProgram(ctx, attempts[len(attempts)-1], Outcome{ExitCode: code}, nil))
				if code == 0 {
					m.attempts[len(attempts)-1] = AttemptSucceeded
					m.status, m.finished = RunSucceeded, m.now
				} else {
					m.attempts[len(attempts)-1] = AttemptFailed
					m.fail()
				}
			case "cancel":
				_, err := s.CancelRun(ctx, testOwner, run.ID)
				check(rt, err)
				if m.status == RunRunning {
					m.attempts[len(attempts)-1] = AttemptCanceled
				}
				m.status, m.finished = RunCanceled, m.now
			case "cancel terminal":
				got, err := s.CancelRun(ctx, testOwner, run.ID)
				check(rt, err)
				if got.Status != m.status || !got.FinishedAt.Equal(at(m.finished)) {
					rt.Fatalf("cancel changed terminal %s at %ds: got %s at %s", m.status, m.finished, got.Status, got.FinishedAt)
				}
			case "late signal":
				msg := event(task, fmt.Sprintf("late-%d", step))
				_, err := s.acceptSignal(ctx, task, msg, Signal{RunID: run.ID, WaitKey: key, Payload: []byte("too late")})
				wantError(rt, err, ErrInvalidSignal)
			case "stale":
				old := attempts[0]
				wantError(rt, s.CheckpointAttempt(ctx, testOwner, run.ID, old.Attempt.ID, []byte("stale")), ErrStaleAttempt)
				wantError(rt, s.finishProgram(ctx, old, Outcome{}, nil), ErrStaleAttempt)
			}

			rt.Logf("step %d: %s at %ds: %s (%d failures)", step, action, m.now, m.status, m.failures)
			got, err := s.GetRun(ctx, testOwner, run.ID)
			check(rt, err)
			active := ""
			if m.status == RunRunning {
				active = attempts[len(attempts)-1].Attempt.ID
			}
			var finished time.Time
			if m.status != RunQueued && m.status != RunRunning && m.status != RunWaiting {
				finished = at(m.finished)
			}
			commandStop := ""
			if len(m.attempts) > 0 && m.attempts[len(m.attempts)-1] == AttemptCanceled {
				commandStop = "unconfirmed" // this runner has no process-stop capability
			}
			if got.Status != m.status || got.ActiveAttemptID != active || got.Failures != m.failures || got.AttemptCount != len(attempts) ||
				got.CommandStop != commandStop || got.Owner != testOwner || got.TaskID != task.ID || string(got.Input) != "original input" || string(got.Checkpoint) != m.checkpoint ||
				got.WaitKey != m.waitKey || string(got.Signal) != m.signal || !got.ReadyAt.Equal(at(m.ready)) ||
				!got.Deadline.Equal(at(modelRunLimit)) || !got.FinishedAt.Equal(finished) {
				rt.Logf("got %+v\nwant %+v, command stop %q", got, m, commandStop)
				rt.Fatal("Run differs from model")
			}
			history, err := s.ListAttempts(ctx, testOwner, run.ID)
			check(rt, err)
			if len(history) != len(m.attempts) {
				rt.Fatalf("got %d attempts; want statuses %v", len(history), m.attempts)
			}
			for i, a := range history {
				if a.Status != m.attempts[i] || a.ID != attempts[i].Attempt.ID || a.Number != i+1 || a.FinishedAt.IsZero() != (a.Status == AttemptRunning) {
					rt.Logf("attempt %d = %+v; want status %s", i+1, a, m.attempts[i])
					rt.Fatal("Attempt differs from model")
				}
			}
		}
	})
}
