package toolruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/toolruntime/catalog"
	"github.com/tetratelabs/wazero/experimental"
)

func TestPinnedModuleInstanceLifecycle(t *testing.T) {
	binary, err := os.ReadFile(filepath.Join("testdata", "handler.wasm"))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "module.wasm")
	if err = os.WriteFile(path, binary, 0600); err != nil {
		t.Fatal(err)
	}
	artifact := catalog.Artifact{Path: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(binary)), Runtime: catalog.HandlerRuntime, Handler: "echo"}
	actor := identity.Actor{Namespace: "tenant", Principal: identity.Principal{SubjectID: "reader", Kind: identity.User}}
	register := func(a catalog.Artifact, deadline time.Duration) (catalog.Program, catalog.Binding, error) {
		b := catalog.Binding{Namespace: actor.Namespace, CapabilityID: "echo", CapabilityRevision: "v1", CommandID: "demo", CommandRevision: a.Revision()}
		prepared, err := catalog.PrepareRegistration(b, a, nil, deadline, 4096, 4096)
		if err != nil {
			return nil, b, err
		}
		p, err := Activate(t.Context(), prepared, nil)
		if p != nil {
			t.Cleanup(func() {
				if err := p.Close(context.Background()); err != nil {
					t.Error(err)
				}
			})
		}
		return p, b, err
	}
	p, b, err := register(artifact, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	changed := artifact
	changed.Handler = "spin"
	if _, err := catalog.PrepareRegistration(b, changed, nil, time.Second, 4096, 4096); err == nil {
		t.Fatal("changed handler accepted under old revision")
	}
	changed.Handler = "absent"
	if _, _, err := register(changed, time.Second); err == nil {
		t.Fatal("undefined handler accepted")
	}
	changed.Handler = "spin"
	spin, spinBinding, err := register(changed, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	changed.Handler = "bad"
	bad, badBinding, err := register(changed, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := catalog.PrepareRegistration(b, artifact, nil, time.Second, 4096, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = register(artifact, time.Second); err == nil {
		t.Fatal("replacement file accepted with original digest")
	}
	fromPrepared, err := Activate(t.Context(), prepared, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fromPrepared.Close(context.Background()) })
	if duplicate, err := Activate(t.Context(), prepared, nil); err == nil {
		_ = duplicate.Close(context.Background())
		t.Fatal("the same prepared registration activated twice")
	}
	var closed atomic.Int32
	ctx := experimental.WithCloseNotifier(t.Context(), experimental.CloseNotifyFunc(func(context.Context, uint32) { closed.Add(1) }))
	input := []byte(`{"title":"A Field Guide","handler":"spin"}`)
	other := b
	other.CapabilityRevision = "v2"
	if out, err := p.Invoke(ctx, other, actor, input); out != nil || !errors.Is(err, command.ErrRegisteredDenied) {
		t.Fatalf("invalid revision executed: %s %v", out, err)
	}
	if out, err := p.Invoke(ctx, b, actor, []byte("[]")); out != nil || !errors.Is(err, command.ErrInvalidCommandInput) {
		t.Fatalf("invalid input accepted: %s %v", out, err)
	}
	if closed.Load() != 0 {
		t.Fatal("denied input allocated a guest instance")
	}
	for range 2 {
		out, err := fromPrepared.Invoke(ctx, b, actor, input)
		if !bytes.Equal(out, input) || err != nil {
			t.Fatalf("pinned handler/state isolation: %s, %v", out, err)
		}
	}
	if out, err := bad.Invoke(ctx, badBinding, actor, input); out != nil || !errors.Is(err, command.ErrInvalidCommandOutput) {
		t.Fatalf("invalid result: %s %v", out, err)
	}
	if out, err := spin.Invoke(ctx, spinBinding, actor, input); out != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("compute-bound handler was not interrupted: %s %v", out, err)
	}
	if got := closed.Load(); got != 4 {
		t.Fatalf("guest close notifications = %d, want one per executed invocation (4)", got)
	}
}
