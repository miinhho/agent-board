package tracecontext

import (
	"context"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const oldParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-03"

func TestRestoreLegacyRunTrace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ctx = trace.ContextWithRemoteSpanContext(ctx, Parse(oldParent))
	bag, err := baggage.Parse("startup=private")
	if err != nil {
		t.Fatal(err)
	}
	ctx = baggage.ContextWithBaggage(ctx, bag)
	restored := Restore(ctx, oldParent+"\nvendor=legacy")
	got := trace.SpanContextFromContext(restored)
	if !got.IsValid() || !got.IsRemote() || got.TraceState().String() != "vendor=legacy" || got.TraceFlags() != trace.FlagsSampled|trace.FlagsRandom || Parent(restored) != oldParent {
		t.Fatalf("legacy persisted parent did not round trip: %v", got)
	}
	if got, _ := restored.Deadline(); got.IsZero() {
		t.Fatal("restoring trace context dropped the worker deadline")
	}
	if baggage.FromContext(restored).Len() != 0 {
		t.Fatal("restored Run inherited startup baggage")
	}
	for _, saved := range []string{"", "broken\nvendor=legacy"} {
		if trace.SpanContextFromContext(Restore(ctx, saved)).IsValid() {
			t.Fatal("untraced/invalid row inherited the ambient worker span")
		}
	}
	if got := trace.SpanContextFromContext(Restore(ctx, oldParent+"\nbad state")); !got.IsValid() || got.TraceState().Len() != 0 {
		t.Fatal("invalid legacy vendor state must not invalidate the valid parent")
	}
}

func TestPropagatorOnlyJoinableParent(t *testing.T) {
	input := propagation.HeaderCarrier(http.Header{
		"Traceparent": {oldParent}, "Tracestate": {"vendor=private"},
		"Baggage": {"label=private"}, "Authorization": {"private"},
	})
	ctx := Propagator{}.Extract(t.Context(), input)
	if Parent(ctx) != oldParent || trace.SpanContextFromContext(ctx).TraceState().Len() != 0 || baggage.FromContext(ctx).Len() != 0 {
		t.Fatal("extraction lost the parent or attached untrusted metadata")
	}
	http.Header(input).Add(Header, oldParent)
	if got := Parent(Propagator{}.Extract(t.Context(), input)); got != "" {
		t.Fatal("duplicate parent was accepted")
	}
	ctx = Restore(t.Context(), oldParent+"\nvendor=legacy")
	bag, err := baggage.Parse("label=private")
	if err != nil {
		t.Fatal(err)
	}
	ctx = baggage.ContextWithBaggage(ctx, bag)
	out := propagation.MapCarrier{}
	Propagator{}.Inject(ctx, out)
	if len(out) != 1 || out.Get(Header) != oldParent || Store(ctx) != oldParent+"\nvendor=legacy" {
		t.Fatal("outbound propagation or persisted representation crossed its trace boundary")
	}
}
