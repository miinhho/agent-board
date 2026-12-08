package toolruntime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/tetratelabs/wazero/experimental"
)

func TestCredentialFIFORejectedBeforeAllocation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "automation.token")
	if err := syscall.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	p, b, actor := credentialProgram(t, "echo", path, "https://service.invalid/catalog")
	var closed atomic.Int32
	ctx := experimental.WithCloseNotifier(t.Context(), experimental.CloseNotifyFunc(func(context.Context, uint32) { closed.Add(1) }))
	input := []byte(`{"title":"Field Guide"}`)
	if out, err := p.Invoke(ctx, b, actor, input); out != nil || !errors.Is(err, ErrDenied) || closed.Load() != 0 {
		t.Fatalf("FIFO should be rejected without waiting for a writer or allocating a guest: %v; guests %d", err, closed.Load())
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(fixtureToken), 0600); err != nil {
		t.Fatal(err)
	}
	// A pending earlier read cannot extend another caller's acquisition deadline.
	select {
	case p.grant.readSlot <- struct{}{}:
	case <-time.After(time.Second):
		t.Fatal("credential read did not release its slot")
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	out, err := p.Invoke(short, b, actor, input)
	cancel()
	<-p.grant.readSlot
	if out != nil || !errors.Is(err, context.DeadlineExceeded) || closed.Load() != 0 {
		t.Fatalf("expired acquisition allocated guest: %v", err)
	}
	if out, err := p.Invoke(ctx, b, actor, input); string(out) != string(input) || err != nil || closed.Load() != 1 {
		t.Fatalf("file replacement did not restore clean invocation: %v; guests %d", err, closed.Load())
	}
}
