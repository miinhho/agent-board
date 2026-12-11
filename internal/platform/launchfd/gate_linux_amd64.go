package launchfd

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

var errGate = errors.New("native launch scope gate refused")

type cgroupIdentity struct{ device, inode uint64 }

func identifyCgroup(fd int) cgroupIdentity {
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0022 != 0 || st.Uid != 0 {
		return cgroupIdentity{}
	}
	return cgroupIdentity{st.Dev, st.Ino}
}

// The installed scope supplies pinned, trusted parent directories and fixed
// leaves; the contents of a capsule or command never reach this entry point.
// Keep the caller's parent descriptors open until acquisition finishes.
type installedGate struct {
	gateRoot, cgroupRoot int
	lock                 fileIdentity
	group                cgroupIdentity
}

type scopeGate struct {
	lock, group, events, kill int
	child                     *os.Process
	pidfd                     int
	done                      chan error
}

func acquireGate(ctx context.Context, profile installedGate) (_ *scopeGate, err error) {
	if unix.Geteuid() != 0 || profile.lock == (fileIdentity{}) || profile.group == (cgroupIdentity{}) ||
		identifyCgroup(profile.cgroupRoot) == (cgroupIdentity{}) {
		return nil, errGate
	}
	g := &scopeGate{lock: -1, group: -1, events: -1, kill: -1, pidfd: -1}
	defer func() {
		if err != nil {
			g.release()
		}
	}()
	g.lock, err = openConfined(profile.gateRoot, "scope.lock", unix.O_RDWR|unix.O_NONBLOCK)
	if err != nil {
		return nil, errGate
	}
	var st unix.Stat_t
	if unix.Fstat(g.lock, &st) != nil || st.Mode != unix.S_IFREG|0600 || st.Nlink != 1 || st.Uid != 0 ||
		identityOnExt4(g.lock) != profile.lock || unix.Flock(g.lock, unix.LOCK_EX|unix.LOCK_NB) != nil {
		return nil, errGate
	}
	g.group, err = openConfined(profile.cgroupRoot, "worker", unix.O_PATH|unix.O_DIRECTORY)
	var fs unix.Statfs_t
	if err != nil || unix.Fstatfs(g.group, &fs) != nil || fs.Type != unix.CGROUP2_SUPER_MAGIC || identifyCgroup(g.group) != profile.group {
		return nil, errGate
	}
	if !fixedCgroupValue(g.group, "cgroup.type", "domain\n") ||
		!fixedCgroupValue(g.group, "cgroup.max.descendants", "0\n") ||
		!protectedCgroupFile(g.group, "cgroup.procs") || !protectedCgroupFile(g.group, "cgroup.threads") {
		return nil, errGate
	}
	g.events, err = openConfined(g.group, "cgroup.events", unix.O_RDONLY)
	if err == nil {
		g.kill, err = openConfined(g.group, "cgroup.kill", unix.O_WRONLY)
	}
	if err != nil || g.drain(ctx) != nil {
		return nil, errGate
	}
	return g, nil
}

func fixedCgroupValue(group int, name, expected string) bool {
	fd, err := openConfined(group, name, unix.O_RDONLY)
	if err != nil {
		return false
	}
	defer closeFD(fd)
	var buf [32]byte
	n, err := unix.Read(fd, buf[:])
	return err == nil && string(buf[:n]) == expected
}

func protectedCgroupFile(group int, name string) bool {
	fd, err := openConfined(group, name, unix.O_PATH)
	if err != nil {
		return false
	}
	defer closeFD(fd)
	var st unix.Stat_t
	return unix.Fstat(fd, &st) == nil && st.Uid == 0 && st.Mode&unix.S_IFMT == unix.S_IFREG && st.Mode&0022 == 0
}

// A failure leaves a live holder fenced. A replacement still has to acquire
// the same lock and drain this same enrolled cgroup from scratch.
func (g *scopeGate) close(ctx context.Context) error {
	if g.lock < 0 {
		return nil
	}
	if g.drain(ctx) != nil {
		return errGate
	}
	if g.child != nil {
		_ = g.reap(ctx)
		if g.child != nil {
			return errGate
		}
	}
	g.release()
	return nil
}

func (g *scopeGate) release() {
	for _, fd := range [...]int{g.kill, g.events, g.group, g.lock} {
		closeFD(fd)
	}
	g.kill, g.events, g.group, g.lock = -1, -1, -1, -1
}

func (g *scopeGate) drain(ctx context.Context) error {
	empty, err := g.empty()
	if err != nil || empty {
		return err
	}
	if writeAll(g.kill, []byte{'1'}) != nil {
		return errGate
	}
	for {
		if ctx.Err() != nil {
			return errGate
		}
		empty, err := g.empty()
		if err != nil || empty {
			return err
		}
		poll := [...]unix.PollFd{{Fd: int32(g.events), Events: unix.POLLPRI | unix.POLLERR}}
		_, err = unix.Poll(poll[:], 25)
		if err != nil && err != unix.EINTR {
			return errGate
		}
	}
}

func (g *scopeGate) empty() (bool, error) {
	var buf [512]byte
	n, err := unix.Pread(g.events, buf[:], 0)
	if err != nil || n == len(buf) {
		return false, errGate
	}
	return parsePopulated(buf[:n])
}

func parsePopulated(data []byte) (bool, error) {
	found, empty := false, false
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		key, value, _ := bytes.Cut(line, []byte{' '})
		if string(key) != "populated" {
			continue
		}
		if found || (string(value) != "0" && string(value) != "1") {
			return false, errGate
		}
		found, empty = true, string(value) == "0"
	}
	if !found {
		return false, errGate
	}
	return empty, nil
}

// installedStage is private to the host component, not a request interface.
// The stage executable/argv and extra installed inputs come only from the
// fixed host composition. stdin is the gate's one-shot start barrier.
type installedStage struct {
	executable          string
	argv                []string
	output, diagnostics *os.File
	inputs              []*os.File
}

// stageStartFailure preserves the fixed refusal while exposing only a
// bounded phase and numeric errno to the protected fixture.
type stageStartFailure struct {
	phase string
	errno unix.Errno
}

func (e stageStartFailure) Error() string { return errGate.Error() }
func (e stageStartFailure) Unwrap() error { return errGate }

func refuseStageStart(phase string, err error) error {
	var errno unix.Errno
	_ = errors.As(err, &errno)
	return stageStartFailure{phase: phase, errno: errno}
}

func (g *scopeGate) start(ctx context.Context, stage installedStage) error {
	if g.child != nil || g.lock < 0 || ctx.Err() != nil || !filepath.IsAbs(stage.executable) || filepath.Clean(stage.executable) != stage.executable {
		return refuseStageStart("preconditions", nil)
	}
	empty, err := g.empty()
	if err != nil {
		return refuseStageStart("read-events", err)
	}
	if !empty {
		return refuseStageStart("scope-populated", nil)
	}
	read, release, err := os.Pipe()
	if err != nil {
		return refuseStageStart("start-pipe", err)
	}
	defer func() { _ = read.Close(); _ = release.Close() }()
	g.pidfd = -1
	g.child, err = os.StartProcess(stage.executable, stage.argv, &os.ProcAttr{
		Dir: "/", Env: []string{}, Files: append([]*os.File{read, stage.output, stage.diagnostics}, stage.inputs...),
		Sys: &syscall.SysProcAttr{Cloneflags: unix.CLONE_NEWNS, UseCgroupFD: true, CgroupFD: g.group, PidFD: &g.pidfd},
	})
	if err != nil {
		return refuseStageStart("start-process", err)
	}
	g.done = make(chan error, 1)
	go func(child *os.Process, done chan error) {
		state, err := child.Wait()
		if err != nil || !state.Success() {
			err = errGate
		}
		done <- err
	}(g.child, g.done)
	// No stage mount/record operation starts until the exact child is tracked.
	if !PIDAlive(g.pidfd) {
		return refuseStageStart("child-pidfd-not-live", nil)
	}
	if ctx.Err() != nil {
		return refuseStageStart("start-deadline", nil)
	}
	if _, err := release.Write([]byte{'1'}); err != nil {
		return refuseStageStart("release-stage", err)
	}
	return nil
}

func (g *scopeGate) reap(ctx context.Context) error {
	select {
	case err := <-g.done:
		closeFD(g.pidfd)
		g.child, g.pidfd, g.done = nil, -1, nil
		return err
	case <-ctx.Done():
		return errGate
	}
}
