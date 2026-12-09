//go:build unix

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"
)

var shutdownSignals = []os.Signal{os.Interrupt, syscall.SIGHUP, syscall.SIGTERM}

func prepareChild(cmd *exec.Cmd) error {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return adoptOrphans()
}

func stopChild(process *os.Process, done <-chan error) error {
	pgid := -process.Pid
	if err := syscall.Kill(pgid, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("terminate child process group: %w", err)
	}
	deadline := time.NewTimer(childStopTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	forced := false
	var waitErr error
	for {
		if done == nil {
			// Wait has already reaped the leader. On Linux, reap any orphaned
			// descendants adopted by this process, even if PID 1 doesn't reap.
			for {
				pid, err := syscall.Wait4(pgid, nil, syscall.WNOHANG, nil)
				if err != nil || pid <= 0 {
					break
				}
			}
			if err := syscall.Kill(pgid, 0); errors.Is(err, syscall.ESRCH) {
				return waitErr
			} else if err != nil {
				return errors.Join(waitErr, fmt.Errorf("check child process group: %w", err))
			}
		}
		select {
		case err := <-done:
			waitErr = unexpectedWaitError(err)
			done = nil
		case <-ticker.C:
		case <-deadline.C:
			if forced {
				return errors.Join(waitErr, errors.New("child process group did not stop after SIGKILL"))
			}
			if err := syscall.Kill(pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				return errors.Join(waitErr, fmt.Errorf("kill child process group: %w", err))
			}
			forced = true
			deadline.Reset(childStopTimeout)
		}
	}
}
