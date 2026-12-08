package serverdb

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestInvalidDSNDoesNotLeak(t *testing.T) {
	for _, driver := range []string{"mysql", "postgres"} {
		_, err := Open(t.Context(), driver, "private-password%zz")
		if err == nil || strings.Contains(err.Error(), "private-password") {
			t.Fatal("expected a redacted startup error for", driver)
		}
	}
}

func TestOpenHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := Open(ctx, "postgres", "postgres://localhost/test")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
}
