package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func registeredFixture(namespace string) (command.RegisteredPin, identity.Actor) {
	return command.RegisteredPin{
		Namespace: namespace, CapabilityID: "capability", CapabilityRevision: "v1",
		CommandID: "command", CommandRevision: "revision", Mode: command.RegisteredHandlerMode, Digest: strings.Repeat("a", 64),
	}, identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "owner"}}
}

func allowRegistered(context.Context) error { return nil }

func TestRegisteredCommandsRejectBeforeInvocation(t *testing.T) {
	pin, owner := registeredFixture("team-a")
	runtimes := map[command.RegisteredPin]RegisteredRuntime{pin: {
		Permits: func(actor identity.Actor) bool { return actor.SubjectID == owner.SubjectID },
		Invoke: func(context.Context, identity.Actor, json.RawMessage) (json.RawMessage, error) {
			return nil, command.ErrInvalidCommandOutput
		},
	}}
	commands, err := NewRegisteredCommands(runtimes, 1, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	delete(runtimes, pin) // Caller changes must not replace installed policy.

	for _, tc := range []struct {
		name   string
		change func(*command.RegisteredPin, *identity.Actor)
	}{
		{"invalid digest", func(p *command.RegisteredPin, _ *identity.Actor) { p.Digest = strings.Repeat("A", 64) }},
		{"different digest", func(p *command.RegisteredPin, _ *identity.Actor) { p.Digest = strings.Repeat("b", 64) }},
		{"different mode", func(p *command.RegisteredPin, _ *identity.Actor) { p.Mode = command.RegisteredCLIMode }},
		{"different capability", func(p *command.RegisteredPin, _ *identity.Actor) { p.CapabilityID = "other" }},
		{"different capability revision", func(p *command.RegisteredPin, _ *identity.Actor) { p.CapabilityRevision = "v2" }},
		{"different command", func(p *command.RegisteredPin, _ *identity.Actor) { p.CommandID = "other" }},
		{"different command revision", func(p *command.RegisteredPin, _ *identity.Actor) { p.CommandRevision = "other" }},
		{"different namespace", func(_ *command.RegisteredPin, a *identity.Actor) { a.Namespace = "team-b" }},
		{"different user", func(_ *command.RegisteredPin, a *identity.Actor) { a.SubjectID = "stranger" }},
		{"workload", func(_ *command.RegisteredPin, a *identity.Actor) { a.Kind = identity.Workload }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, actor := pin, owner
			tc.change(&request, &actor)
			_, err := commands.Invoke(t.Context(), actor, request, nil, func(context.Context) error {
				t.Error("rejected request reached live admission")
				return nil
			})
			if !errors.Is(err, command.ErrRegisteredDenied) {
				t.Fatalf("Invoke error = %v; want denied", err)
			}
		})
	}

	for _, tc := range []struct {
		name  string
		admit func(context.Context) error
		want  error
	}{
		{"no admission", nil, command.ErrRegisteredUnavailable},
		{"revoked", func(context.Context) error { return command.ErrRegisteredDenied }, command.ErrRegisteredDenied},
		{"authority down", func(context.Context) error { return errors.New("internal authority detail") }, command.ErrRegisteredUnavailable},
		{"admitted", allowRegistered, command.ErrInvalidCommandOutput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := commands.Invoke(t.Context(), owner, pin, nil, tc.admit); err != tc.want {
				t.Fatalf("Invoke error = %v; want %v", err, tc.want)
			}
		})
	}
}

func TestRegisteredCommandsAdmissionAndInvocationShareCapacity(t *testing.T) {
	pinA, actorA := registeredFixture("team-a")
	pinB, actorB := registeredFixture("team-b")
	pinC, actorC := registeredFixture("team-c")
	entered := make(chan struct{})
	started := make(chan struct{})
	runtime := RegisteredRuntime{
		Permits: func(identity.Actor) bool { return true },
		Invoke: func(ctx context.Context, actor identity.Actor, input json.RawMessage) (json.RawMessage, error) {
			if actor == actorA && string(input) == `{"denied":true}` {
				t.Error("canceled admission reached runtime")
			}
			if actor == actorB && string(input) == `{"block":true}` {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return json.RawMessage(`{"ok":true}`), nil
		},
	}
	commands, err := NewRegisteredCommands(map[command.RegisteredPin]RegisteredRuntime{pinA: runtime, pinB: runtime, pinC: runtime}, 2, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	doneA := make(chan error, 1)
	go func() {
		_, err := commands.Invoke(ctxA, actorA, pinA, json.RawMessage(`{"denied":true}`), func(ctx context.Context) error {
			close(entered)
			<-ctx.Done()
			return nil // The executor must still honor cancellation.
		})
		doneA <- err
	}()
	<-entered
	assertOverloaded := func(actor identity.Actor, pin command.RegisteredPin) {
		t.Helper()
		_, err := commands.Invoke(t.Context(), actor, pin, nil, func(context.Context) error {
			t.Error("overloaded request reached live admission")
			return nil
		})
		if !errors.Is(err, command.ErrRegisteredOverload) {
			t.Fatalf("Invoke error = %v; want overload", err)
		}
	}
	assertOverloaded(actorA, pinA)

	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	doneB := make(chan error, 1)
	go func() {
		_, err := commands.Invoke(ctxB, actorB, pinB, json.RawMessage(`{"block":true}`), allowRegistered)
		doneB <- err
	}()
	select {
	case <-started:
	case err := <-doneB:
		t.Fatalf("another namespace did not start with global capacity available: %v", err)
	}
	assertOverloaded(actorC, pinC)

	cancelA()
	if err := <-doneA; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled admission error = %v", err)
	}
	cancelB()
	if err := <-doneB; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled invocation error = %v", err)
	}
	if out, err := commands.Invoke(t.Context(), actorA, pinA, nil, allowRegistered); err != nil || string(out) != `{"ok":true}` {
		t.Fatalf("reused slot = %s, %v", out, err)
	}
}

func TestRegisteredCommandsCloseDrainsCleanup(t *testing.T) {
	pin, actor := registeredFixture("team-a")
	started, canceled, cleanup := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer func() { close(cleanup) }()
	commands, err := NewRegisteredCommands(map[command.RegisteredPin]RegisteredRuntime{pin: {
		Permits: func(identity.Actor) bool { return true },
		Invoke: func(ctx context.Context, _ identity.Actor, _ json.RawMessage) (json.RawMessage, error) {
			close(started)
			<-ctx.Done()
			close(canceled)
			<-cleanup
			return nil, ctx.Err()
		},
	}}, 1, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := commands.Invoke(t.Context(), actor, pin, nil, allowRegistered)
		done <- err
	}()
	<-started

	stop, cancel := context.WithCancel(t.Context())
	cancel()
	if err := commands.Close(stop); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close before invocation cleanup = %v; want canceled wait", err)
	}
	<-canceled
	if _, err := commands.Invoke(t.Context(), actor, pin, nil, func(context.Context) error {
		t.Error("closed executor reached live admission")
		return nil
	}); !errors.Is(err, command.ErrRegisteredUnavailable) {
		t.Fatalf("Invoke after close = %v; want unavailable", err)
	}
	cleanup <- struct{}{}
	if err := commands.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled invocation error = %v", err)
	}
}

func TestRegisteredCommandsTimeoutIncludesAdmission(t *testing.T) {
	pin, actor := registeredFixture("team-a")
	commands, err := NewRegisteredCommands(map[command.RegisteredPin]RegisteredRuntime{pin: {
		Permits: func(identity.Actor) bool { return true },
		Invoke: func(context.Context, identity.Actor, json.RawMessage) (json.RawMessage, error) {
			t.Error("expired admission reached runtime")
			return nil, nil
		},
	}}, 1, 1, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, err = commands.Invoke(ctx, actor, pin, nil, func(ctx context.Context) error {
		<-ctx.Done()
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatalf("Invoke error = %v, parent error = %v; want configured deadline only", err, ctx.Err())
	}
}
