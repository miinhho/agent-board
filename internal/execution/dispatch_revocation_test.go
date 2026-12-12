package execution

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/platform/dbtest"
)

type firstRevocationRead struct {
	Store
	entered chan<- []string
	release <-chan struct{}
}

func (s *firstRevocationRead) ActiveAttempts(ctx context.Context, ids []string) (map[string]struct{}, error) {
	if s.entered != nil {
		s.entered <- ids
		s.entered = nil
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Store.ActiveAttempts(ctx, ids)
}

func TestPeerReconciliationRevokesOnlyOldLocalAttempt(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var open func() (Store, error)
			if backend == "sqlite" {
				path := filepath.Join(t.TempDir(), "peer.sqlite")
				open = func() (Store, error) { return OpenSQLiteStore(t.Context(), path) }
			} else {
				dsn := dbtest.DSN(t, backend)
				open = func() (Store, error) { return OpenServerStore(t.Context(), backend, dsn) }
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			type call struct {
				input AttemptInput
				ctx   context.Context
			}
			openWorker := func(started chan<- call, exited chan<- error) *Service {
				t.Helper()
				store, err := open()
				check(t, err)
				t.Cleanup(func() { check(t, store.Close()) })
				s, err := NewService(store, Config{MaxConcurrent: 4, Runner: programFunc(func(ctx context.Context, in AttemptInput) (Outcome, error) {
					started <- call{in, ctx}
					<-ctx.Done()
					if exited != nil {
						exited <- ctx.Err()
					}
					return Outcome{}, ctx.Err()
				})})
				check(t, err)
				t.Cleanup(func() { check(t, s.Stop(context.Background())) })
				return s
			}
			localStarted, peerStarted := make(chan call, 1), make(chan call, 2)
			exited := make(chan error, 1)
			local, peer := openWorker(localStarted, exited), openWorker(peerStarted, nil)
			started := time.Now()
			local.setTestClock(func() time.Time { return started })
			runSpec := spec()
			runSpec.RetryDelay = time.Second
			task := makeTask(t, local, "task", runSpec)
			run := makeRun(t, local, task, "original", nil)
			checking, gate := make(chan []string, 1), make(chan struct{})
			release := sync.OnceFunc(func() { close(gate) })
			defer release()
			local.store = &firstRevocationRead{Store: local.store, entered: checking, release: gate}
			check(t, local.Start(ctx))
			old := awaitDispatch(t, ctx, localStarted, "original local attempt")
			ids := awaitDispatch(t, ctx, checking, "local revocation read")
			if old.input.Run.ID != run.ID || len(ids) != 1 || ids[0] != old.input.Attempt.ID {
				t.Fatalf("revocation lookup was not scoped to the exact local call: %v", ids)
			}

			leaseEnd := old.input.Attempt.Deadline
			peer.setTestClock(func() time.Time { return leaseEnd })
			check(t, peer.store.Reconcile(ctx, time.Time{}))
			peer.setTestClock(func() time.Time { return leaseEnd.Add(time.Second) })
			unrelated := makeRun(t, peer, task, "unrelated", nil)
			check(t, peer.Start(ctx))
			first := awaitDispatch(t, ctx, peerStarted, "first peer attempt")
			second := awaitDispatch(t, ctx, peerStarted, "second peer attempt")
			replacement, other := first, second
			if first.input.Run.ID == unrelated.ID {
				replacement, other = second, first
			}
			if replacement.input.Run.ID != run.ID || replacement.input.Attempt.ID == old.input.Attempt.ID || other.input.Run.ID != unrelated.ID {
				t.Fatalf("peer did not start the replacement and unrelated Run: %s, %s", first.input.Run.ID, second.input.Run.ID)
			}
			if old.ctx.Err() != nil {
				t.Fatalf("old attempt already lost its context before the revocation check: %v", old.ctx.Err())
			}
			release()
			wantError(t, awaitDispatch(t, ctx, exited, "revocation of the old attempt"), context.Canceled)
			if replacement.ctx.Err() != nil || other.ctx.Err() != nil {
				t.Fatal("the old attempt's revocation interrupted a live peer call")
			}

			active, err := peer.store.ActiveAttempts(ctx, nil)
			check(t, err)
			if len(active) != 0 {
				t.Fatalf("empty lookup returned live peer attempts: %v", active)
			}
			active, err = peer.store.ActiveAttempts(ctx, []string{replacement.input.Attempt.ID})
			check(t, err)
			if _, ok := active[replacement.input.Attempt.ID]; !ok || len(active) != 1 {
				t.Fatalf("lookup for only the replacement returned %v", active)
			}
			ids = make([]string, 257)
			ids[0] = replacement.input.Attempt.ID
			for i := 1; i < len(ids)-1; i++ {
				ids[i] = fmt.Sprintf("unknown-%d", i)
			}
			ids[len(ids)-1] = other.input.Attempt.ID
			active, err = peer.store.ActiveAttempts(ctx, ids)
			check(t, err)
			if len(active) != 2 {
				t.Fatalf("multi-batch lookup returned %v", active)
			}
			for _, live := range []call{replacement, other} {
				if _, ok := active[live.input.Attempt.ID]; !ok {
					t.Fatalf("lookup lost active attempt %q", live.input.Attempt.ID)
				}
			}
		})
	}
}
