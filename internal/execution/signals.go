package execution

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/tracecontext"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// SignalCommit describes a newly accepted transition. Replays return only RunID.
type SignalCommit struct {
	RunID        string
	Outcome      string
	TraceContext string
}
type signalAcceptance struct {
	SignalCommit
	origins   runOrigins
	publisher string
}

func (s *Service) persistSignal(ctx context.Context, task Task, delivery Delivery, signal Signal) (signalAcceptance, error) {
	return s.persistInboxSignal(ctx, task, delivery, signal, s.store.CommitSignal)
}

func (s *Service) persistInboxSignal(ctx context.Context, task Task, delivery Delivery, signal Signal, commit func(context.Context, Task, string, Signal, RunOrigin) (SignalCommit, error)) (signalAcceptance, error) {
	if delivery.Namespace != task.Owner.Namespace || task.Spec.SignalSubscriptionID == "" || delivery.SubscriptionID != task.Spec.SignalSubscriptionID || delivery.Publisher != task.Spec.SignalPublisher ||
		delivery.MessageID == "" || (signal.RunID == "") != (signal.WaitKey == "") || (signal.RunID == "" && task.Spec.Schedule.Kind != ScheduleEvent) {
		return signalAcceptance{}, ErrInvalidSignal
	}
	var accepted signalAcceptance
	result, err := commit(ctx, task, delivery.MessageID, signal, s.captureOrigins(ctx, &accepted.origins))
	accepted.SignalCommit = result
	accepted.publisher = delivery.PublisherTraceparent
	if err == nil {
		s.nudge()
	}
	return accepted, err
}

func (s *Service) observeSignal(accepted signalAcceptance, persistErr error) {
	defer accepted.origins.finish(persistErr)
	if persistErr != nil || accepted.Outcome == "" ||
		(s.config.Tracer == nil && s.config.ObserveSignal == nil) {
		return
	}
	ctx := context.Background()
	parent := tracecontext.Parse(accepted.publisher)
	outcome := accepted.Outcome
	var span trace.Span
	if len(accepted.origins) > 0 {
		span = accepted.origins[0].span
	}
	if outcome != "event" {
		ctx = s.runTraceParent(ctx, accepted.TraceContext)
		if trace.SpanContextFromContext(ctx).IsValid() {
			ctx, span = s.config.Tracer.Start(ctx, "execution.run.resume_signal",
				trace.WithAttributes(attribute.String("agent_board.run.id", accepted.RunID)))
			defer span.End()
		}
	}
	linked := span != nil && span.IsRecording() && parent.IsValid()
	if span != nil {
		ctx = trace.ContextWithSpan(ctx, span)
		if linked {
			span.AddLink(trace.Link{SpanContext: parent})
		}
		span.AddEvent("execution.signal.accepted", trace.WithAttributes(attribute.String("agent_board.signal.outcome", outcome)))
	}
	if observe := s.config.ObserveSignal; observe != nil {
		observe(ctx, accepted.RunID, outcome, linked)
	}
}

// Keep Inbox concurrency independent of the runner lease limit.
const inboxClaimLimit = 4

type InboxBinding struct {
	TaskID       string
	Owner        identity.Actor
	Subscription string
}

func (s *Service) inboxLoop(ctx context.Context) {
	tick := time.NewTimer(0)
	defer tick.Stop()
	var workers sync.WaitGroup
	defer workers.Wait()
	// Every active worker can report completion even after cancellation.
	finished := make(chan InboxBinding, inboxClaimLimit)
	active := make(map[InboxBinding]struct{}, inboxClaimLimit)
	var snapshot, pending []InboxBinding
	cache := s.inboxBindingWake != nil
	dirty, refreshPending := true, false
	for ctx.Err() == nil {
		for len(active) < inboxClaimLimit && ctx.Err() == nil {
			if len(pending) == 0 {
				if !refreshPending {
					break
				}
				pending, refreshPending = snapshot, false
			}
			binding := pending[0]
			pending = pending[1:]
			if _, busy := active[binding]; busy {
				continue
			}
			active[binding] = struct{}{}
			workers.Go(func() {
				s.pollInboxBinding(ctx, binding)
				finished <- binding
			})
		}
		select {
		case binding := <-finished:
			delete(active, binding)
			continue
		case <-s.inboxBindingWake:
			dirty = true
		case <-tick.C:
			dirty = dirty || (!cache && len(pending) == 0)
		case <-ctx.Done():
			return
		}
		if dirty {
			// Only consume cues before reading. A commit during the read
			// must leave a cue for another refresh.
			select {
			case <-s.inboxBindingWake:
			default:
			}
			bindings, err := s.store.InboxBindings(ctx)
			if err == nil {
				snapshot, dirty = bindings, false
				// Finish the current round, then poll the fresh snapshot
				// without waiting for the next delivery tick.
				refreshPending = cache && len(pending) != 0 && len(bindings) != 0
			} else if ctx.Err() == nil {
				s.config.Logger.Error("poll execution subscriptions", "error", err)
			}
		}
		// A refresh never cuts short a pending round or forgets active workers.
		if len(pending) == 0 {
			pending, refreshPending = snapshot, false
		}
		if !cache {
			snapshot = nil
		}
		if !cache || dirty || len(snapshot) != 0 {
			tick.Reset(s.config.PollInterval)
		} else {
			tick.Stop()
		}
	}
}

func (s *Service) pollInboxBinding(ctx context.Context, binding InboxBinding) {
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	var err error
	if s.managedInbox != nil {
		err = s.consumeManagedInbox(claimCtx, binding)
	} else {
		err = s.consumeInbox(claimCtx, s.config.InboxFor(binding.Owner), binding)
	}
	cancel()
	if err != nil && ctx.Err() == nil {
		s.config.Logger.Error("consume execution signal", "task", binding.TaskID, "error", err)
	}
}

func (s *Service) consumeInbox(ctx context.Context, inbox Inbox, binding InboxBinding) error {
	if inbox == nil {
		return ErrUnauthorized
	}
	delivery, found, err := inbox.Claim(ctx, binding.Subscription)
	if err != nil || !found {
		return err
	}
	// Never settle a claim outside this binding, even as a rejection.
	if delivery.Namespace != binding.Owner.Namespace || delivery.SubscriptionID != binding.Subscription {
		return ErrInvalidSignal
	}
	var accepted signalAcceptance
	signal, decodeErr := s.config.DecodeSignal(delivery)
	if decodeErr != nil {
		err = ErrInvalidSignal
	} else {
		task, loadErr := s.store.GetTask(ctx, binding.Owner, binding.TaskID)
		if loadErr != nil {
			return loadErr
		}
		accepted, err = s.persistSignal(ctx, task, delivery, signal)
	}
	return s.settleInbox(ctx, inbox, delivery.Lease, accepted, err, nil)
}

func (s *Service) settleInbox(ctx context.Context, inbox Inbox, lease Lease, accepted signalAcceptance, persistErr error, authorizeReject func(context.Context) error) error {
	err := persistErr
	switch {
	case persistErr == nil:
		err = inbox.Ack(ctx, lease)
	case errors.Is(persistErr, ErrInvalidSignal):
		if authorizeReject != nil {
			if err = authorizeReject(ctx); err != nil {
				s.observeSignal(accepted, persistErr)
				return err
			}
		}
		err = inbox.Reject(ctx, lease, "unauthorized or invalid execution signal")
	}
	// A synchronous exporter must not delay settling the lease.
	s.observeSignal(accepted, persistErr)
	if errors.Is(err, ErrStaleLease) {
		return nil // Receipt survives a stale/lost ACK and will deduplicate redelivery.
	}
	return err
}
