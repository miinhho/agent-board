package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"time"
)

var shutdownSignals = []os.Signal{os.Interrupt}

func prepareChild(*exec.Cmd) error { return nil }

func stopChild(process *os.Process, done <-chan error) error {
	if done == nil {
		return nil
	}
	// Windows console interrupts can reach the child directly. We can wait for
	// or kill that process, but do not promise containment of its descendants.
	if err := process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("kill child process: %w", err)
	}
	timer := time.NewTimer(childStopTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return unexpectedWaitError(err)
	case <-timer.C:
		return errors.New("child process did not stop after termination")
	}
}
