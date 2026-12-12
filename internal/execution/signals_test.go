package execution

import (
	"context"
	"errors"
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
		const count = inboxClaimLimit + 2
		started := make(chan string, count+1)
		release := make(map[string]chan struct{}, count)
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
		s, assignments := installedInboxTest(t, sqliteAssignmentFixture(t), Config{
			ExclusiveDispatch: true, PollInterval: 10 * time.Millisecond,
		}, provider)
		setInstalledTestAssignment(t, assignments, "assign", "worker-a", 0)
		tasks := make([]Task, 0, count)
		for n := range count {
			spec := signalSpec()
			spec.SignalSubscriptionID = strconv.Itoa(n)
			tasks = append(tasks, makeTask(t, s, strconv.Itoa(n), spec))
			release[spec.SignalSubscriptionID] = make(chan struct{})
		}
		defer startTestInboxLoop(t, s)()

		time.Sleep(3 * s.config.PollInterval)
		synctest.Wait()
		if len(started) != inboxClaimLimit {
			t.Fatalf("started %d claims while all claims were blocked; want %d", len(started), inboxClaimLimit)
		}
		for range inboxClaimLimit {
			<-started
		}
		newTask := makeTask(t, s, "new", signalSpec())
		synctest.Wait()
		if len(started) != 0 {
			t.Fatal("binding refresh added workers while all slots were occupied")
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
		// Free a slot without releasing the two other original claims.
		close(release[tasks[inboxClaimLimit].Spec.SignalSubscriptionID])
		time.Sleep(s.config.PollInterval)
		synctest.Wait()
		for len(started) > 0 {
			if <-started == newTask.Spec.SignalSubscriptionID {
				return
			}
		}
		t.Fatal("new binding was not polled while original claims were still active")
	})
}

type inboxBindingReads struct {
	Store
	count atomic.Int32
	after func(context.Context, int32) error
}

func (s *inboxBindingReads) InboxBindings(ctx context.Context) ([]InboxBinding, error) {
	bindings, err := s.Store.InboxBindings(ctx)
	n := s.count.Add(1)
	if err == nil && s.after != nil {
		err = s.after(ctx, n)
	}
	return bindings, err
}

func startTestInboxLoop(t *testing.T, s *Service) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.inboxLoop(ctx)
	}()
	return func() { cancel(); <-done }
}

func installedInboxTest(t *testing.T, open installedOpen, cfg Config, consumer Inbox) (*Service, *WorkloadAssignmentService) {
	t.Helper()
	store, err := open(t.Context())
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	cfg.DecodeSignal = decodeEvent
	cfg.ManagedInboxFor = func(context.Context, InboxBinding, string) (ManagedInboxConsumer, error) {
		return ManagedInboxConsumer{Inbox: consumer, Admit: func(context.Context) error { return nil }}, nil
	}
	return installedServices(t, store, cfg, nil)
}

func TestGuardedInboxBindingSnapshot(t *testing.T) {
	for _, configured := range []bool{false, true} {
		t.Run(fmt.Sprintf("configured=%t", configured), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var claims atomic.Int32
				s, assignments := installedInboxTest(t, sqliteAssignmentFixture(t), Config{
					ExclusiveDispatch: true, PollInterval: 10 * time.Millisecond,
				}, pollingInbox{claim: func(context.Context, string) (Delivery, bool, error) {
					claims.Add(1)
					return Delivery{}, false, nil
				}})
				if configured {
					setInstalledTestAssignment(t, assignments, "initial", "worker-a", 0)
					makeTask(t, s, "bound", signalSpec())
				}
				reads := &inboxBindingReads{Store: s.store}
				s.store = reads
				stop := startTestInboxLoop(t, s)
				defer stop()
				for range 3 {
					time.Sleep(s.config.PollInterval)
					synctest.Wait()
				}
				initial := claims.Load()
				t.Logf("idle window: %d binding reads, %d managed claims", reads.count.Load(), initial)
				if n := reads.count.Load(); n != 1 || (!configured && initial != 0) || (configured && initial < 3) {
					t.Fatalf("initial idle window: %d binding reads, %d claims", n, initial)
				}
				if configured {
					setInstalledTestAssignment(t, assignments, "rotate", "worker-b", 1)
					time.Sleep(2 * s.config.PollInterval)
					synctest.Wait()
					if n := claims.Load(); n != initial {
						t.Fatalf("cached binding claimed with mismatched assignment: %d -> %d claims", initial, n)
					}
					setInstalledTestAssignment(t, assignments, "return", "worker-a", 2)
					time.Sleep(2 * s.config.PollInterval)
					synctest.Wait()
					if claims.Load() <= initial {
						t.Fatal("cached binding did not reauthorize after assignment returned")
					}
				}
				stop()
				defer startTestInboxLoop(t, s)()
				synctest.Wait()
				if n := reads.count.Load(); n != 2 {
					t.Fatalf("expected exactly one read per start, got %d", n)
				}
			})
		})
	}
}

func TestInboxBindingCommitDuringReloadAndRefreshRetry(t *testing.T) {
	for _, kind := range []ScheduleKind{ScheduleEvent, ScheduleManual} {
		t.Run(string(kind), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				firstRead, releaseRead := make(chan struct{}), make(chan struct{})
				claimed := make(chan string, 4)
				s, assignments := installedInboxTest(t, sqliteAssignmentFixture(t), Config{
					ExclusiveDispatch: true, PollInterval: time.Hour,
				}, pollingInbox{claim: func(_ context.Context, subscription string) (Delivery, bool, error) {
					claimed <- subscription
					return Delivery{}, false, nil
				}})
				setInstalledTestAssignment(t, assignments, "assign", "worker-a", 0)
				reads := &inboxBindingReads{Store: s.store, after: func(ctx context.Context, n int32) error {
					switch n {
					case 1:
						close(firstRead)
						select {
						case <-releaseRead:
						case <-ctx.Done():
							return ctx.Err()
						}
					case 2:
						return errors.New("transient binding read failure")
					}
					return nil
				}}
				s.store = reads
				defer startTestInboxLoop(t, s)()
				<-firstRead
				for _, subscription := range []string{"first", "second"} {
					spec := signalSpec()
					spec.Schedule.Kind, spec.SignalSubscriptionID = kind, subscription
					task := makeTask(t, s, subscription, spec)
					if task.InitialRunID != "" {
						t.Fatalf("%s binding unexpectedly created a Run", kind)
					}
				}
				close(releaseRead)
				synctest.Wait()
				if n := reads.count.Load(); n != 2 {
					t.Fatalf("two writes during reload should leave one pending refresh, got %d total reads", n)
				}
				time.Sleep(s.config.PollInterval)
				synctest.Wait()
				got := make(map[string]bool)
				for len(claimed) > 0 {
					got[<-claimed] = true
				}
				if n := reads.count.Load(); n != 3 || !got["first"] || !got["second"] {
					t.Fatalf("failed refresh did not retry and discover both commits: %d reads, claims %v", n, got)
				}
				if _, err := s.CreateTask(t.Context(), testOwner, "first", signalSpec()); !errors.Is(err, ErrConflict) {
					t.Fatalf("expected conflicting reservation, got %v", err)
				}
				makeTask(t, s, "unbound", spec())
				synctest.Wait()
				if n := reads.count.Load(); n != 3 {
					t.Fatalf("failed and unbound reservations triggered a binding reload: %d reads", n)
				}
			})
		})
	}
}

func TestGuardedInboxBindingReplayDoesNotReload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type pausedReplay struct{}
		prepared, resume := make(chan struct{}), make(chan struct{})
		admit := func(ctx context.Context, _, _, _ string) error {
			if ctx.Value(pausedReplay{}) == nil {
				return nil
			}
			close(prepared)
			select {
			case <-resume:
				// The reservation transaction must replay the winner even
				// when the losing caller's admission was denied.
				return ErrUnauthorized
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		store, err := sqliteAssignmentFixture(t)(t.Context())
		check(t, err)
		defer func() { check(t, store.Close()) }()
		s, assignments := installedServices(t, store, Config{
			ExclusiveDispatch: true, PollInterval: time.Hour, DecodeSignal: decodeEvent,
			ManagedInboxFor: func(context.Context, InboxBinding, string) (ManagedInboxConsumer, error) {
				return ManagedInboxConsumer{
					Inbox: pollingInbox{claim: func(context.Context, string) (Delivery, bool, error) {
						return Delivery{}, false, nil
					}},
					Admit: func(context.Context) error { return nil },
				}, nil
			},
		}, admit)
		setInstalledTestAssignment(t, assignments, "assign", "worker-a", 0)
		reads := &inboxBindingReads{Store: s.store}
		s.store = reads
		defer startTestInboxLoop(t, s)()
		synctest.Wait()

		request := signalSpec()
		type result struct {
			task Task
			err  error
		}
		replayed := make(chan result, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			task, err := s.CreateTask(context.WithValue(ctx, pausedReplay{}, true), testOwner, "bound", request)
			replayed <- result{task, err}
		}()
		<-prepared
		winner := makeTask(t, s, "bound", request)
		synctest.Wait()
		if n := reads.count.Load(); n != 2 {
			t.Fatalf("want one startup read and one read after insertion, got %d", n)
		}
		close(resume)
		got := <-replayed
		check(t, got.err)
		if got.task.ID != winner.ID {
			t.Fatalf("concurrent replay returned %q instead of %q", got.task.ID, winner.ID)
		}
		synctest.Wait()
		if n := reads.count.Load(); n != 2 {
			t.Fatalf("transactional replay reloaded bindings: %d reads", n)
		}
		for range 3 {
			if got := makeTask(t, s, "bound", request); got.ID != winner.ID {
				t.Fatalf("exact replay returned %q instead of %q", got.ID, winner.ID)
			}
			synctest.Wait()
			if n := reads.count.Load(); n != 2 {
				t.Fatalf("exact replay reloaded bindings: %d reads", n)
			}
		}
	})
}

func TestCommittedBindingWakesInboxBeforeOriginEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	tracer, observing, release := blockedDispatchSpan(t, "execution.run.origin")
	claimed := make(chan string, 1)
	s, assignments := installedInboxTest(t, sqliteAssignmentFixture(t), Config{
		ExclusiveDispatch: true, PollInterval: time.Hour, Tracer: tracer,
	}, pollingInbox{claim: func(_ context.Context, subscription string) (Delivery, bool, error) {
		claimed <- subscription
		return Delivery{}, false, nil
	}})
	setInstalledTestAssignment(t, assignments, "assign", "worker-a", 0)
	ready := make(chan struct{})
	s.store = &inboxBindingReads{Store: s.store, after: func(_ context.Context, n int32) error {
		if n == 1 {
			close(ready)
		}
		return nil
	}}
	defer startTestInboxLoop(t, s)()
	defer release()
	awaitDispatch(t, ctx, ready, "empty binding snapshot")
	spec := signalSpec()
	spec.Schedule.Kind = ScheduleImmediate
	created := make(chan error, 1)
	go func() {
		_, err := s.CreateTask(ctx, testOwner, "bound", spec)
		created <- err
	}()
	awaitDispatch(t, ctx, observing, "blocked origin observer")
	if got := awaitDispatch(t, ctx, claimed, "claim from a committed binding"); got != spec.SignalSubscriptionID {
		t.Fatalf("claimed subscription %q; want %q", got, spec.SignalSubscriptionID)
	}
	release()
	check(t, awaitDispatch(t, ctx, created, "CreateTask result"))
}

func TestSharedInboxBindingRefreshDiscoversPeerCommit(t *testing.T) {
	for _, driver := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			var open installedOpen
			if driver == "sqlite" {
				open = sqliteAssignmentFixture(t)
			} else {
				_, open = installedServerFixture(t, driver)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			claimed := make(chan string, 1)
			s, assignments := installedInboxTest(t, open, Config{PollInterval: 20 * time.Millisecond},
				pollingInbox{claim: func(ctx context.Context, subscription string) (Delivery, bool, error) {
					select {
					case claimed <- subscription:
					case <-ctx.Done():
					}
					return Delivery{}, false, nil
				}})
			setInstalledTestAssignment(t, assignments, "assign", "worker-a", 0)
			peerStore, err := open(ctx)
			check(t, err)
			defer func() { check(t, peerStore.Close()) }()
			peer, _ := installedServices(t, peerStore, Config{}, nil)
			ready := make(chan struct{})
			s.store = &inboxBindingReads{Store: s.store, after: func(_ context.Context, n int32) error {
				if n == 1 {
					close(ready)
				}
				return nil
			}}
			defer startTestInboxLoop(t, s)()
			awaitDispatch(t, ctx, ready, "empty binding snapshot")
			task := makeTask(t, peer, "peer", signalSpec())
			if got := awaitDispatch(t, ctx, claimed, "poll of binding committed by another store"); got != task.Spec.SignalSubscriptionID {
				t.Fatalf("claimed subscription %q; want %q", got, task.Spec.SignalSubscriptionID)
			}
		})
	}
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
