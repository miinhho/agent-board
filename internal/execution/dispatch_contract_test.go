package execution

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
)

func TestSQLiteDispatchContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dispatch.sqlite")
	checkConcurrentDispatch(t, func() (Store, error) { return OpenSQLiteStore(t.Context(), path) })
}

// Each call to open must return an independent connection to the same store.
func checkConcurrentDispatch(t *testing.T, open func() (Store, error)) {
	t.Helper()
	var services [2]*Service
	for i := range services {
		store, err := open()
		check(t, err)
		t.Cleanup(func() { check(t, store.Close()) })
		services[i], err = NewService(store, Config{MaxConcurrent: 2, Runner: programFunc(func(context.Context, AttemptInput) (Outcome, error) { return Outcome{}, nil })})
		check(t, err)
	}
	task := makeTask(t, services[0], "task", spec())
	var runs [2]Run
	var claims [2]ClaimedAttempt
	var errors [2]error
	concurrently := func(op func(int, *Service) error) {
		start := make(chan struct{})
		var workers sync.WaitGroup
		for i, s := range services {
			workers.Go(func() { <-start; errors[i] = op(i, s) })
		}
		close(start)
		workers.Wait()
		for _, err := range errors {
			check(t, err)
		}
	}
	concurrently(func(i int, s *Service) error {
		var err error
		runs[i], err = s.StartRun(t.Context(), task.Owner, task.ID, "same request", []byte("input"))
		return err
	})
	if runs[0].ID == "" || runs[0].ID != runs[1].ID {
		t.Fatalf("concurrent request retries returned different Runs: %+v", runs)
	}
	concurrently(func(i int, s *Service) error {
		var err error
		claims[i], err = s.store.Claim(t.Context(), s.config.MaxConcurrent)
		return err
	})
	history, err := services[0].ListAttempts(t.Context(), task.Owner, runs[0].ID)
	check(t, err)
	if len(history) != 1 || history[0].Number != 1 || history[0].Status != AttemptRunning {
		t.Fatalf("expected one leased Attempt despite spare capacity: %+v", history)
	}
	winners := 0
	for _, claim := range claims {
		if claim.Attempt.ID != "" {
			winners++
			if claim.Attempt.ID != history[0].ID || claim.Run.ID != runs[0].ID || string(claim.Run.Input) != "input" {
				t.Fatalf("claimed different work from the committed Run: %+v", claim)
			}
		}
	}
	if winners != 1 {
		t.Fatalf("received %d claims for the same dispatch", winners)
	}
}
