//go:build launchfd_native_fixture

package launchfd

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// These controls exist only in the isolated test executable, not in the
// library or host launch ABI. No production-purpose capsule is produced.
var stageFixtureActor = flag.String("launchfd-fixture-actor", "", "private native fixture actor")

const fixtureRecord = "native kernel-stage witness (not an admission envelope)"

func TestNativeKernelStageFixture(t *testing.T) {
	if os.Getenv("AGENT_BOARD_NATIVE_LAUNCHFD_FIXTURE") != "disposable-vm" || os.Geteuid() != 0 {
		t.Fatal("requires explicit protected disposable native VM authorization")
	}
	selfNS, err := os.Readlink("/proc/self/ns/mnt")
	fixtureCheck(t, err)
	initNS, err := os.Readlink("/proc/1/ns/mnt")
	fixtureCheck(t, err)
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	fixtureCheck(t, err)
	if selfNS == initNS || strings.Contains(string(mounts), " shared:") {
		t.Fatal("refusing fixture setup outside a private mount namespace")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	work, err := os.MkdirTemp("/run", "agent-board-launchfd-")
	fixtureCheck(t, err)
	t.Cleanup(func() { fixtureCheck(t, os.RemoveAll(work)) })
	cgroup, err := os.MkdirTemp("/sys/fs/cgroup", "agent-board-launchfd-")
	fixtureCheck(t, err)
	t.Cleanup(func() { fixtureCheck(t, os.Remove(cgroup)) })
	fixtureCheck(t, os.Mkdir(filepath.Join(cgroup, "worker"), 0700))
	fixtureCheck(t, os.WriteFile(filepath.Join(cgroup, "worker", "cgroup.max.descendants"), []byte("0"), 0))
	t.Cleanup(func() {
		fd, err := unix.Open(filepath.Join(cgroup, "worker", "cgroup.kill"), unix.O_WRONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		fixtureCheck(t, err)
		defer closeFD(fd)
		fixtureCheck(t, writeAll(fd, []byte{'1'}))
		events, err := unix.Open(filepath.Join(cgroup, "worker", "cgroup.events"), unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		fixtureCheck(t, err)
		defer closeFD(events)
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		g := scopeGate{events: events, kill: fd}
		fixtureCheck(t, g.drain(cleanup))
		fixtureCheck(t, os.Remove(filepath.Join(cgroup, "worker")))
	})
	volume := filepath.Join(work, "volume")
	fixtureCheck(t, os.Mkdir(volume, 0700))
	image := filepath.Join(work, "volume.img")
	f, err := os.OpenFile(image, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	fixtureCheck(t, err)
	fixtureCheck(t, f.Truncate(32<<20))
	fixtureCheck(t, f.Close())
	fixtureCommand(t, "mkfs.ext4", "-F", "-q", image)
	fixtureCommand(t, "mount", "-t", "ext4", "-o", "loop,acl,nosuid,nodev", image, volume)
	t.Cleanup(func() { fixtureCheck(t, unix.Unmount(volume, 0)) })
	fixtureCheck(t, os.WriteFile(filepath.Join(volume, "scope.lock"), nil, 0600))
	original, err := os.Executable()
	fixtureCheck(t, err)
	exe := filepath.Join(work, "stage-test")
	data, err := os.ReadFile(original)
	fixtureCheck(t, err)
	fixtureCheck(t, os.WriteFile(exe, data, 0500))

	gateRoot := fixtureOpen(t, volume, unix.O_PATH|unix.O_DIRECTORY)
	groupRoot := fixtureOpen(t, cgroup, unix.O_PATH|unix.O_DIRECTORY)
	lock, err := openConfined(gateRoot, "scope.lock", unix.O_RDONLY)
	fixtureCheck(t, err)
	group, err := openConfined(groupRoot, "worker", unix.O_PATH|unix.O_DIRECTORY)
	fixtureCheck(t, err)
	profile := installedGate{gateRoot: gateRoot, cgroupRoot: groupRoot, lock: identityOnExt4(lock), group: identifyCgroup(group)}
	closeFD(lock)
	closeFD(group)
	args := []string{exe, "-test.run=^TestNativeStageActor$"}
	installedVolume := os.NewFile(uintptr(fixtureDup(t, gateRoot)), "installed volume")
	defer func() { fixtureCheck(t, installedVolume.Close()) }()
	profileFile, err := os.Open(work)
	fixtureCheck(t, err)
	defer func() { fixtureCheck(t, profileFile.Close()) }()
	launch := func(g *scopeGate) (*os.File, *bufio.Reader) {
		t.Helper()
		r, w, err := os.Pipe()
		fixtureCheck(t, err)
		t.Cleanup(func() { fixtureCheck(t, r.Close()) })
		ackRead, ackWrite, err := os.Pipe()
		fixtureCheck(t, err)
		t.Cleanup(func() { _ = ackWrite.Close() })
		argv := append(append([]string(nil), args...), "-launchfd-fixture-actor=stage")
		err = g.start(ctx, installedStage{executable: exe, argv: argv, output: w, diagnostics: os.Stderr,
			inputs: []*os.File{profileFile, installedVolume, ackRead}})
		var failure stageStartFailure
		if errors.As(err, &failure) {
			t.Fatalf("LAUNCHFD_START refused phase=%s errno=%d", failure.phase, failure.errno)
		}
		fixtureCheck(t, err)
		fixtureCheck(t, ackRead.Close())
		fixtureCheck(t, w.Close())
		fixtureCheck(t, r.SetReadDeadline(time.Now().Add(7*time.Second)))
		return ackWrite, bufio.NewReader(r)
	}
	assertStage := func(label string, g *scopeGate, reader *bufio.Reader) {
		t.Helper()
		out, err := reader.ReadString('\n')
		fixtureCheck(t, err)
		if out != "stage-held-anchor-and-seals\n" {
			t.Fatal("stage did not verify the actual proc, ext4 and sealed bytes")
		}
		fixturePlacement(t, label, os.Getpid(), g.child.Pid, g.group, filepath.Join(cgroup, "worker"))
	}
	g, err := acquireGate(ctx, profile)
	fixtureCheck(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		fixtureCheck(t, g.close(cleanup))
	})
	ack, output := launch(g)
	assertStage("first", g, output)
	if duplicate, err := acquireGate(ctx, profile); err == nil {
		_ = duplicate.close(ctx)
		t.Fatal("a second holder acquired the scope during the stage")
	}
	_, err = ack.Write([]byte{'1'})
	fixtureCheck(t, err)
	fixtureCheck(t, ack.Close())
	fixtureCheck(t, g.reap(ctx))
	fixtureCheck(t, g.close(ctx))

	// Use a second independent root parent and kill it, leaving a real live
	// worker in the old leaf. The replacement must drain the same object.
	gateFile := os.NewFile(uintptr(fixtureDup(t, gateRoot)), "fixture gate root")
	groupFile := os.NewFile(uintptr(fixtureDup(t, groupRoot)), "fixture cgroup root")
	parent := exec.CommandContext(ctx, exe, "-test.run=^TestNativeStageActor$", "-launchfd-fixture-actor=orphan-parent")
	parent.ExtraFiles = []*os.File{profileFile, gateFile, groupFile}
	parent.Stderr = os.Stderr
	out, err := parent.StdoutPipe()
	fixtureCheck(t, err)
	fixtureCheck(t, parent.Start())
	fixtureCheck(t, gateFile.Close())
	fixtureCheck(t, groupFile.Close())
	defer func() { _ = parent.Process.Kill(); _ = parent.Wait() }()
	line, err := bufio.NewReader(out).ReadString('\n')
	fixtureCheck(t, err)
	var orphanPID, orphanGroup int
	if n, err := fmt.Sscanf(line, "orphan-ready %d %d\n", &orphanPID, &orphanGroup); err != nil || n != 2 || orphanPID <= 0 || orphanGroup <= 2 {
		t.Fatal("old root parent did not place a live worker")
	}
	fixturePlacement(t, "orphan", parent.Process.Pid, orphanPID, orphanGroup, filepath.Join(cgroup, "worker"))
	fixtureCheck(t, parent.Process.Kill())
	_ = parent.Wait()
	worker, err := openConfined(groupRoot, "worker", unix.O_PATH|unix.O_DIRECTORY)
	fixtureCheck(t, err)
	defer closeFD(worker)
	events, err := openConfined(worker, "cgroup.events", unix.O_RDONLY)
	fixtureCheck(t, err)
	defer closeFD(events)
	probe := scopeGate{events: events}
	if empty, err := probe.empty(); err != nil || empty {
		t.Fatal("parent death did not leave a real populated scope")
	}
	replacement, err := acquireGate(ctx, profile)
	fixtureCheck(t, err)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		fixtureCheck(t, replacement.close(cleanup))
	}()
	if empty, err := probe.empty(); err != nil || !empty {
		t.Fatal("replacement acquired authority without draining the old worker")
	}
	ack, output = launch(replacement)
	assertStage("replacement", replacement, output)
	_, err = ack.Write([]byte{'1'})
	fixtureCheck(t, err)
	fixtureCheck(t, ack.Close())
	fixtureCheck(t, replacement.reap(ctx))
}

func TestNativeStageActor(t *testing.T) {
	mode := *stageFixtureActor
	if mode == "" {
		t.Skip("fixture subprocess only")
	}
	if os.Geteuid() != 0 {
		t.Fatal("fixture stage must run in its disposable root setup context")
	}
	profile := os.NewFile(3, "fixture profile")
	defer func() { fixtureCheck(t, profile.Close()) }()
	installedVolume := os.NewFile(4, "installed volume")
	defer func() { fixtureCheck(t, installedVolume.Close()) }()
	work, err := os.Readlink("/proc/self/fd/3") // Fixture discovery only; production proc setup does not use this path.
	fixtureCheck(t, err)
	volume := filepath.Join(work, "volume")
	if mode == "orphan-parent" {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		lock, err := openConfined(4, "scope.lock", unix.O_RDONLY)
		fixtureCheck(t, err)
		defer closeFD(lock)
		group, err := openConfined(5, "worker", unix.O_PATH|unix.O_DIRECTORY)
		fixtureCheck(t, err)
		defer closeFD(group)
		g, err := acquireGate(ctx, installedGate{gateRoot: 4, cgroupRoot: 5, lock: identityOnExt4(lock), group: identifyCgroup(group)})
		fixtureCheck(t, err)
		defer func() { fixtureCheck(t, g.close(ctx)) }()
		r, w, err := os.Pipe()
		fixtureCheck(t, err)
		defer func() { fixtureCheck(t, r.Close()) }()
		exe := filepath.Join(work, "stage-test")
		fixtureCheck(t, g.start(ctx, installedStage{executable: exe, argv: []string{exe, "-test.run=^TestNativeStageActor$", "-launchfd-fixture-actor=hold"}, output: w, diagnostics: os.Stderr, inputs: []*os.File{profile, installedVolume}}))
		fixtureCheck(t, w.Close())
		line, err := bufio.NewReader(r).ReadString('\n')
		fixtureCheck(t, err)
		if line != "stage-held-anchor-and-seals\n" {
			t.Fatal("old worker did not enter the cold-start witness")
		}
		_, err = fmt.Fprintln(os.Stdout, "orphan-ready", g.child.Pid, g.group)
		fixtureCheck(t, err)
		<-ctx.Done()
		return
	}
	if mode != "stage" && mode != "hold" {
		t.Fatal("unknown private fixture mode")
	}
	var start [1]byte
	if _, err := io.ReadFull(os.Stdin, start[:]); err != nil || start[0] != '1' {
		t.Fatal("stage started without the tracked-child release")
	}
	proc, pin, err := detachedProc(work)
	fixtureCheck(t, err)
	defer func() { fixtureCheck(t, proc.Close()) }()
	if pin.Inode != 1 || pin.MountID == 0 {
		t.Fatal("detached proc root did not have a kernel fingerprint")
	}
	entries, err := os.ReadDir(work)
	fixtureCheck(t, err)
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "proc-") {
			t.Fatal("temporary proc mount remained attached")
		}
	}
	root := fixtureOpen(t, volume, unix.O_PATH|unix.O_DIRECTORY)
	if _, err := ext4Root(root, identityOnExt4(int(installedVolume.Fd()))); err != nil {
		t.Fatal("whole ext4 root did not stay attached")
	}
	record, err := sealedRecord(proc, []byte(fixtureRecord), 128)
	fixtureCheck(t, err)
	defer func() { fixtureCheck(t, record.Close()) }()
	body, err := io.ReadAll(record)
	fixtureCheck(t, err)
	fd := record.Fd()
	seals, err := unix.FcntlInt(fd, unix.F_GET_SEALS, 0)
	fixtureCheck(t, err)
	flags, err := unix.FcntlInt(fd, unix.F_GETFL, 0)
	fixtureCheck(t, err)
	if string(body) != fixtureRecord || seals&capsuleSeals != capsuleSeals || flags&unix.O_ACCMODE != unix.O_RDONLY {
		t.Fatal("record is not the expected sealed read-only inode")
	}
	_, err = fmt.Fprintln(os.Stdout, "stage-held-anchor-and-seals")
	fixtureCheck(t, err)
	if mode == "hold" {
		<-time.After(14 * time.Second)
		return
	}
	// StartProcess obtains the pipe through File.Fd, which makes it blocking.
	// Restore nonblocking mode before wrapping it so Go registers a poll FD.
	fixtureCheck(t, unix.SetNonblock(5, true))
	ack := os.NewFile(5, "fixture completion barrier")
	defer func() { fixtureCheck(t, ack.Close()) }()
	fixtureCheck(t, ack.SetReadDeadline(time.Now().Add(7*time.Second)))
	if _, err := io.ReadFull(ack, start[:]); err != nil || start[0] != '1' {
		t.Fatal("fixture phase ended before the parent observed the pinned live child")
	}
}

// The protected overlay correlates these exact live object observations with
// its independent clone3 syscall trace. Late membership alone is insufficient.
func fixturePlacement(t *testing.T, label string, parent, child, group int, expected string) {
	t.Helper()
	actual, err := os.Readlink(fmt.Sprintf("/proc/%d/fd/%d", parent, group))
	fixtureCheck(t, err)
	membership, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", child))
	fixtureCheck(t, err)
	if actual != expected || string(membership) != "0::"+strings.TrimPrefix(expected, "/sys/fs/cgroup")+"\n" {
		t.Fatal("live stage or launcher's cgroup descriptor does not match the enrolled scope")
	}
	t.Logf("LAUNCHFD_PLACEMENT %s parent=%d child=%d cgroupfd=%d target=%s", label, parent, child, group, expected)
}

func fixtureDup(t *testing.T, fd int) int {
	t.Helper()
	dup, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, 0)
	fixtureCheck(t, err)
	return dup
}

func fixtureOpen(t *testing.T, path string, flags int) int {
	t.Helper()
	fd, err := unix.Open(path, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	fixtureCheck(t, err)
	t.Cleanup(func() { closeFD(fd) })
	return fd
}

func fixtureCommand(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.Command(args[0], args[1:]...).CombinedOutput(); err != nil {
		t.Fatalf("setup command %s failed: %v (%s)", args[0], err, out)
	}
}

func fixtureCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
