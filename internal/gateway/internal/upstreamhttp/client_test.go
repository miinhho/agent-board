package upstreamhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCancellationReachesUpstreamAfterContextIsolation(t *testing.T) {
	guard, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	parent, cancel := context.WithCancel(guard)
	defer cancel()

	type valueKey struct{}
	outbound, stopOutbound := Context(context.WithValue(parent, valueKey{}, "ingress"))
	defer stopOutbound()
	if outbound.Value(valueKey{}) != nil {
		t.Fatal("ingress context value survived isolation")
	}
	deadline, _ := parent.Deadline()
	if got, ok := outbound.Deadline(); !ok || !got.Equal(deadline) {
		t.Fatalf("outbound deadline = %v, want parent deadline %v", got, deadline)
	}
	outbound = context.WithValue(outbound, valueKey{}, "plugin")

	started, canceled := make(chan struct{}), make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-guard.Done():
		}
	}))
	t.Cleanup(upstream.Close)
	client := NewClient(roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if got := r.Context().Value(valueKey{}); got != "plugin" {
			t.Errorf("context value set after isolation = %v, want plugin", got)
		}
		return http.DefaultTransport.RoundTrip(r)
	}))
	req, err := http.NewRequestWithContext(outbound, http.MethodGet, upstream.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		resp, err := client.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		done <- err
	}()

	select {
	case <-started:
	case <-guard.Done():
		t.Fatal("request never reached upstream")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("client returned %v after cancellation, want context.Canceled", err)
		}
	case <-guard.Done():
		t.Fatal("client did not observe cancellation")
	}
	select {
	case <-canceled:
	case <-guard.Done():
		t.Fatal("upstream did not observe cancellation")
	}
}
