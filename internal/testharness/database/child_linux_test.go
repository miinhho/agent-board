package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestCanceledCommandStopsActiveDescendant(t *testing.T) {
	pidFile := filepath.Join(t.TempDir(), "pid")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		finished <- runCommand(ctx, []string{"sh", "-c", `
			sh -c 'trap "" TERM; printf "%s\n" "$$" > "$1"; exec sleep 15' descendant "$1" &
			wait
		`, "leader", pidFile}, nil, os.Stdout)
	}()

	ready, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var pid int
	for pid == 0 {
		select {
		case err := <-finished:
			t.Fatalf("command returned before its descendant started: %v", err)
		case <-ready.Done():
			t.Fatal("descendant did not report its PID")
		case <-ticker.C:
			contents, _ := os.ReadFile(pidFile)
			if strings.HasSuffix(string(contents), "\n") {
				pid, _ = strconv.Atoi(strings.TrimSpace(string(contents)))
			}
		}
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("descendant is not active before cancellation: %v", err)
	}
	cancel()
	shutdown, stop := context.WithTimeout(t.Context(), 2*childStopTimeout+time.Second)
	defer stop()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("command returned %v, want cancellation", err)
		}
	case <-shutdown.Done():
		t.Error("command group shutdown was not bounded")
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		t.Errorf("descendant still exists after cancellation completed: %v", err)
	}
}
