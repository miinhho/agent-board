package execution

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type pollingInbox struct {
	claim func(context.Context, string) (Delivery, bool, error)
	ack   func(context.Context, Lease) error
}

func (i pollingInbox) Claim(ctx context.Context, subscription string) (Delivery, bool, error) {
	return i.claim(ctx, subscription)
}

func (i pollingInbox) Ack(ctx context.Context, lease Lease) error { return i.ack(ctx, lease) }

func (pollingInbox) Reject(_ context.Context, _ Lease, reason string) error {
	return fmt.Errorf("unexpected rejection: %s", reason)
}

func inboxPollFixture(t testing.TB, count int) (*Service, []Task) {
	t.Helper()
	s, err := openServiceForTest(t.Context(), filepath.Join(t.TempDir(), "poll.sqlite"), Config{
		PollInterval: 10 * time.Millisecond,
		Runner:       programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil }),
	})
	check(t, err)
	t.Cleanup(func() { check(t, s.Close()) })
	tasks := make([]Task, 0, count)
	for n := range count {
		spec := signalSpec()
		spec.Schedule.Kind = ScheduleEvent
		spec.SignalSubscriptionID = fmt.Sprintf("binding-%02d", n)
		task, err := s.CreateTask(t.Context(), testOwner, strconv.Itoa(n), spec)
		check(t, err)
		tasks = append(tasks, task)
	}
	return s, tasks
}

func TestInboxSlowClaimDoesNotStarveHealthyBinding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, tasks := inboxPollFixture(t, 2)
		slow, healthy := tasks[0], tasks[1]
		slowStarted := make(chan struct{})
		slowCanceled := make(chan struct{})
		allowSlowReturn := make(chan struct{})
		var slowClaims atomic.Int32
		pending := make(chan Delivery, 2)
		for _, id := range []string{"first", "second"} {
			d := event(healthy, id)
			d.DeliveryID, d.Payload = id, []byte(id)
			pending <- d
		}
		acks := make(chan error, cap(pending))
		provider := pollingInbox{
			claim: func(ctx context.Context, subscription string) (Delivery, bool, error) {
				if subscription == slow.Spec.SignalSubscriptionID {
					first := slowClaims.Add(1) == 1
					if first {
						close(slowStarted)
					}
					<-ctx.Done()
					if first {
						close(slowCanceled)
						<-allowSlowReturn
					}
					return Delivery{}, false, ctx.Err()
				}
				select {
				case d := <-pending:
					return d, true, nil
				default:
					return Delivery{}, false, nil
				}
			},
			ack: func(ctx context.Context, lease Lease) error {
				var input string
				err := s.store.(*testSQLStore).db.QueryRowContext(ctx, `SELECT r.input FROM execution_receipts e JOIN execution_runs r ON r.id = e.run_id
					WHERE e.task_id = ? AND e.message_id = ? AND r.task_id = e.task_id AND r.status = 'queued'`, healthy.ID, lease.DeliveryID).Scan(&input)
				if err == nil && input != lease.DeliveryID {
					err = fmt.Errorf("ACK for %q saw committed Run input %q", lease.DeliveryID, input)
				}
				acks <- err
				return err
			},
		}
		s.config.InboxFor = func(identity.Actor) Inbox { return provider }
		s.config.DecodeSignal = decodeEvent
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.inboxLoop(ctx)
		}()
		defer func() {
			cancel()
			close(allowSlowReturn)
			<-done
		}()
		<-slowStarted
		deadline := time.After(time.Second)
		for n := range cap(pending) {
			select {
			case err := <-acks:
				check(t, err)
			case <-deadline:
				t.Fatalf("healthy delivery %d was not committed and acknowledged while the slow claim was blocked", n+1)
			}
		}
		cancel()
		<-slowCanceled
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("poller stopped before its in-flight claim finished")
		default:
		}
		if got := slowClaims.Load(); got != 1 {
			t.Fatalf("slow subscription had %d overlapping claim calls", got)
		}
	})
}

func TestInboxPollerDrainsPendingBindingsBeforeRepeating(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, tasks := inboxPollFixture(t, inboxClaimLimit+2)
		started := make(chan string, len(tasks))
		release := make(map[string]chan struct{}, len(tasks))
		for _, task := range tasks {
			release[task.Spec.SignalSubscriptionID] = make(chan struct{})
		}
		provider := pollingInbox{claim: func(ctx context.Context, subscription string) (Delivery, bool, error) {
			select {
			case started <- subscription:
			case <-ctx.Done():
				return Delivery{}, false, ctx.Err()
			}
			select {
			case <-release[subscription]:
				return Delivery{}, false, nil
			case <-ctx.Done():
				return Delivery{}, false, ctx.Err()
			}
		}}
		s.config.InboxFor = func(identity.Actor) Inbox { return provider }
		s.config.DecodeSignal = decodeEvent
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.inboxLoop(ctx)
		}()
		defer func() { cancel(); <-done }()

		time.Sleep(3 * s.config.PollInterval)
		synctest.Wait()
		if len(started) != inboxClaimLimit {
			t.Fatalf("started %d claims while all claims were blocked; want %d", len(started), inboxClaimLimit)
		}
		for range inboxClaimLimit {
			<-started
		}
		for n, task := range tasks[inboxClaimLimit:] {
			close(release[tasks[n].Spec.SignalSubscriptionID])
			synctest.Wait()
			select {
			case got := <-started:
				if got != task.Spec.SignalSubscriptionID {
					t.Fatalf("started %q before pending binding %q", got, task.Spec.SignalSubscriptionID)
				}
			default:
				t.Fatalf("free slot left pending binding %q unpolled", task.Spec.SignalSubscriptionID)
			}
		}
	})
}

func bindingForTask(task Task) InboxBinding {
	return InboxBinding{TaskID: task.ID, Owner: task.Owner, Subscription: task.Spec.SignalSubscriptionID}
}

func BenchmarkInboxPollSnapshot(b *testing.B) {
	for _, count := range []int{0, 1, 4} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			s, _ := inboxPollFixture(b, count)
			b.ReportAllocs()
			for b.Loop() {
				bindings, err := s.store.InboxBindings(b.Context())
				if err != nil || len(bindings) != count {
					b.Fatalf("snapshot returned %d bindings: %v", len(bindings), err)
				}
			}
		})
	}
}

func BenchmarkInboxHealthyAck(b *testing.B) {
	const slowClaim = 30 * time.Millisecond
	s, tasks := inboxPollFixture(b, 2)
	slow, healthy := tasks[0], tasks[1]
	var total time.Duration
	n := 0
	s.config.DecodeSignal = decodeEvent
	for b.Loop() {
		ctx, cancel := context.WithTimeout(b.Context(), time.Second)
		started, acked := make(chan struct{}), make(chan time.Duration, 1)
		done := make(chan struct{})
		delivery := event(healthy, strconv.Itoa(n))
		n++
		var start time.Time
		claimed := false
		provider := pollingInbox{
			claim: func(ctx context.Context, subscription string) (Delivery, bool, error) {
				if subscription == slow.Spec.SignalSubscriptionID {
					select {
					case <-started:
					default:
						start = time.Now()
						close(started)
					}
					timer := time.NewTimer(slowClaim)
					defer timer.Stop()
					select {
					case <-timer.C:
						return Delivery{}, false, nil
					case <-ctx.Done():
						return Delivery{}, false, ctx.Err()
					}
				}
				select {
				case <-started:
				case <-ctx.Done():
					return Delivery{}, false, ctx.Err()
				}
				if claimed {
					return Delivery{}, false, nil
				}
				claimed = true
				return delivery, true, nil
			},
			ack: func(context.Context, Lease) error {
				acked <- time.Since(start)
				return nil
			},
		}
		s.config.InboxFor = func(identity.Actor) Inbox { return provider }
		go func() {
			defer close(done)
			s.inboxLoop(ctx)
		}()
		var elapsed time.Duration
		received := false
		select {
		case elapsed = <-acked:
			received = true
		case <-ctx.Done():
		}
		cancel()
		<-done
		if !received {
			b.Fatalf("healthy delivery did not reach ACK (slow claim started: %t, healthy claim accepted: %t)", !start.IsZero(), claimed)
		}
		total += elapsed
	}
	b.ReportMetric(float64(total.Nanoseconds())/float64(b.N), "healthy-ack-ns/op")
}
