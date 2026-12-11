//go:build mountedfile_linux_fixture

package mountedfile

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	nativeOptIn = "AGENT_BOARD_PROTECTED_MOUNT_FIXTURE=1"
	nativeUID   = 27203
	nativeGID   = 27209
	nativeExtra = 27210
	nativePath  = "/etc/agent-board/inputs/vault.json"
	nativeInput = "source\u00a0revision"
	nativeBytes = "mountedfile native fixture bytes"
)

var nativeActor = flag.String("mounted-native-actor", "", "internal protected fixture subprocess stage")

var nativeLeaves = [...]string{"private_readonly", "writable_bind", "shared_bind", "wrong_parent", "foreign_proc", "access_acl", "extra_group"}

// This fixture tests native mountedfile custody only. Same-generation object
// substitution is a separate test for the real deployment enrollment boundary.
func TestMountedNativeKernelFixture(t *testing.T) {
	requireNativeOptIn(t)
	if os.Geteuid() != 0 || os.Getpid() == 1 {
		t.Fatal("requires a root supervisor outside the isolated actor PID namespace")
	}
	for _, path := range []string{"/proc/self/uid_map", "/proc/self/gid_map"} {
		mapping, err := os.ReadFile(path)
		nativeMust(t, err)
		if !slices.Equal(strings.Fields(string(mapping)), []string{"0", "0", "4294967295"}) {
			t.Fatal("requires the native host user namespace")
		}
	}
	release, err := os.ReadFile("/proc/sys/kernel/osrelease")
	nativeMust(t, err)
	if strings.Contains(strings.ToLower(string(release)), "microsoft") {
		t.Fatal("requires a disposable native Linux runner, not WSL")
	}
	t.Logf("kernel=%s arch=%s", strings.TrimSpace(string(release)), runtime.GOARCH)
	nativeCheckAccounts(t)
	parentMount, err := os.Readlink("/proc/self/ns/mnt")
	nativeMust(t, err)
	executable, err := os.Executable()
	nativeMust(t, err)
	binaryBytes, err := os.ReadFile(executable)
	nativeMust(t, err)
	for _, name := range nativeLeaves {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			var fs unix.Statfs_t
			nativeMust(t, unix.Statfs(dir, &fs))
			if fs.Type != unix.EXT4_SUPER_MAGIC || fs.Flags&unix.ST_RDONLY != 0 {
				t.Fatal("protected fixture TMPDIR must be on writable local ext4")
			}
			root := filepath.Join(dir, "root")
			nativeMust(t, os.MkdirAll(filepath.Join(root, filepath.Dir(nativePath)), 0755))
			nativeMust(t, os.Mkdir(filepath.Join(root, "proc"), 0755))
			nativeMust(t, os.WriteFile(filepath.Join(root, nativePath), nil, 0440))
			probe := filepath.Join(root, "probe")
			nativeMust(t, os.WriteFile(probe, binaryBytes, 0755))
			source := filepath.Join(dir, nativeInput)
			nativeMust(t, os.WriteFile(source, []byte(nativeBytes), 0440))
			nativeMust(t, os.Chown(source, 0, nativeGID))
			if name == "access_acl" {
				nativeGrantACL(t, source)
			}
			var sourceStat unix.Stat_t
			nativeMust(t, unix.Stat(source, &sourceStat))
			report := runNativeActor(t, probe, name, dir, parentMount, sourceStat)
			t.Log(report)
		})
	}
}

func runNativeActor(t *testing.T, executable, name, dir, parentMount string, source unix.Stat_t) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestMountedNativeActor$", "-test.count=1", "-mounted-native-actor=watch", "--",
		name, dir, parentMount, strconv.FormatUint(source.Dev, 10), strconv.FormatUint(source.Ino, 10))
	cmd.Env = []string{nativeOptIn}
	cmd.SysProcAttr = &unix.SysProcAttr{Pdeathsig: unix.SIGTERM}
	cmd.Cancel = func() error { return cmd.Process.Signal(unix.SIGTERM) }
	cmd.WaitDelay = 2 * time.Second
	// Keep the watchdog's parent thread alive until it reaps the actor.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	out, err := cmd.CombinedOutput()
	result := "custody"
	if name == "private_readonly" {
		result = "opened"
	}
	marker := []byte("mounted-native-kernel/" + name + "=" + result + "\n")
	if err != nil || bytes.Count(out, marker) != 1 {
		t.Fatalf("native actor did not complete (%v):\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestMountedNativeActor(t *testing.T) {
	if *nativeActor == "" {
		t.Skip("only invoked by TestMountedNativeKernelFixture")
	}
	requireNativeOptIn(t)
	args := flag.Args()
	if len(args) == 0 || !slices.Contains(nativeLeaves[:], args[0]) {
		t.Fatal("expected a known fixture leaf")
	}
	switch *nativeActor {
	case "watch":
		if len(args) != 5 || os.Geteuid() != 0 || os.Getpid() == 1 {
			t.Fatal("expected the root watchdog outside the actor PID namespace")
		}
		watchNativeActor(t, args)
	case "prepare":
		if len(args) != 5 || os.Geteuid() != 0 || os.Getpid() != 1 {
			t.Fatal("expected privileged child setup as isolated PID 1")
		}
		prepareNativeActor(t, args)
	case "probe":
		if len(args) != 3 || os.Getpid() != 1 {
			t.Fatal("expected the read probe as isolated PID 1")
		}
		probeNativeActor(t, args[0], args[1], args[2])
	default:
		t.Fatal("unexpected native fixture stage")
	}
}

func watchNativeActor(t *testing.T, args []string) {
	t.Helper()
	// Linux clears Pdeathsig on the actor's credential drop. The watchdog
	// stays outside the actor's namespaces and never changes credentials.
	ctx, stop := signal.NotifyContext(t.Context(), unix.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	executable, err := os.Executable()
	nativeMust(t, err)
	cmd := exec.CommandContext(ctx, executable, append([]string{"-test.run=^TestMountedNativeActor$", "-test.count=1", "-mounted-native-actor=prepare", "--"}, args...)...)
	cmd.Env = []string{nativeOptIn}
	cmd.SysProcAttr = &unix.SysProcAttr{Cloneflags: unix.CLONE_NEWNS | unix.CLONE_NEWPID | unix.CLONE_NEWNET}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	// CommandContext kills the isolated PID 1 on cancellation; Run reaps it.
	nativeMust(t, cmd.Run())
}

func prepareNativeActor(t *testing.T, args []string) {
	t.Helper()
	name, dir, parentMount := args[0], args[1], args[2]
	ownMount, err := os.Readlink("/proc/self/ns/mnt")
	nativeMust(t, err)
	if ownMount == parentMount {
		t.Fatal("refusing to mount in the supervisor namespace")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	nativeMust(t, unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""))
	root := filepath.Join(dir, "root")
	nativeMust(t, unix.Mount(root, root, "", unix.MS_BIND, ""))
	proc := filepath.Join(root, "proc")
	if name == "foreign_proc" {
		nativeMust(t, unix.Mount("/proc", proc, "", unix.MS_BIND, ""))
	} else {
		nativeMust(t, unix.Mount("proc", proc, "proc", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""))
	}
	slot := filepath.Join(root, nativePath)
	if name == "wrong_parent" {
		parent := filepath.Dir(slot)
		nativeMust(t, unix.Mount(parent, parent, "", unix.MS_BIND, ""))
	}
	nativeMust(t, unix.Mount(filepath.Join(dir, nativeInput), slot, "", unix.MS_BIND, ""))
	if name != "writable_bind" {
		nativeMust(t, unix.Mount("", slot, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY, ""))
	}
	if name == "shared_bind" {
		// All ancestor mounts are private; only this leaf becomes shared.
		nativeMust(t, unix.Mount("", slot, "", unix.MS_SHARED, ""))
	}
	nativeMust(t, unix.Chroot(root))
	nativeMust(t, unix.Chdir("/"))
	for capID := uintptr(0); ; capID++ {
		err := unix.Prctl(unix.PR_CAPBSET_DROP, capID, 0, 0, 0)
		if errors.Is(err, unix.EINVAL) && capID > unix.CAP_SETPCAP {
			break
		}
		nativeMust(t, err)
	}
	nativeMust(t, unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0))
	groups := []int{nativeGID}
	if name == "extra_group" {
		groups = append(groups, nativeExtra)
	}
	nativeMust(t, unix.Setgroups(groups))
	nativeMust(t, unix.Setresgid(nativeGID, nativeGID, nativeGID))
	nativeMust(t, unix.Setresuid(nativeUID, nativeUID, nativeUID))
	caps := [2]unix.CapUserData{}
	nativeMust(t, unix.Capset(&unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}, &caps[0]))
	nativeMust(t, unix.Exec("/probe", []string{"/probe", "-test.run=^TestMountedNativeActor$", "-test.count=1", "-mounted-native-actor=probe", "--", name, args[3], args[4]}, []string{nativeOptIn}))
	t.Fatal("exec did not replace the privileged fixture child")
}

func probeNativeActor(t *testing.T, name, wantDev, wantIno string) {
	t.Helper()
	nativeCheckToken(t, name)
	nativeCheckMount(t, name, wantDev, wantIno)
	f, err := Open(Slot{Parent: filepath.Dir(nativePath), Name: filepath.Base(nativePath), UID: nativeUID, GID: nativeGID}, nativePath)
	if name == "private_readonly" {
		nativeMust(t, err)
		if f == nil {
			t.Fatal("custody returned no file")
		}
		got, readErr := io.ReadAll(io.LimitReader(f, int64(len(nativeBytes))+1))
		nativeMust(t, errors.Join(readErr, f.Close()))
		if string(got) != nativeBytes {
			t.Fatal("did not consume the bound input")
		}
		fmt.Printf("mounted-native-kernel/%s=opened\n", name)
		return
	}
	if f != nil {
		nativeMust(t, f.Close())
		t.Fatal("custody returned a file for the deliberate fault")
	}
	if !errors.Is(err, ErrCustody) {
		t.Fatalf("wanted custody refusal, got %v", err)
	}
	fmt.Printf("mounted-native-kernel/%s=custody\n", name)
}

func nativeCheckToken(t *testing.T, name string) {
	t.Helper()
	var proc unix.Statfs_t
	nativeMust(t, unix.Statfs("/proc", &proc))
	self, err := os.Readlink("/proc/self")
	nativeMust(t, err)
	pid, err := strconv.Atoi(self)
	nativeMust(t, err)
	if proc.Type != unix.PROC_SUPER_MAGIC || pid < 1 || (pid == 1) != (name != "foreign_proc") {
		t.Fatal("did not observe the intended kernel procfs PID view")
	}
	status, err := os.ReadFile("/proc/self/status")
	nativeMust(t, err)
	ids := func(id int) string {
		return strings.TrimSpace(strings.Repeat(strconv.Itoa(id)+" ", 4))
	}
	want := map[string]string{
		"Uid": ids(nativeUID), "Gid": ids(nativeGID), "Groups": strconv.Itoa(nativeGID), "NoNewPrivs": "1",
		"CapInh": "0000000000000000", "CapPrm": "0000000000000000", "CapEff": "0000000000000000",
		"CapBnd": "0000000000000000", "CapAmb": "0000000000000000",
	}
	if name == "extra_group" {
		want["Groups"] += " " + strconv.Itoa(nativeExtra)
	}
	for line := range strings.SplitSeq(string(status), "\n") {
		key, values, _ := strings.Cut(line, ":")
		if expected, ok := want[key]; ok {
			if strings.Join(strings.Fields(values), " ") != expected {
				t.Fatalf("actor has unexpected %s: %q", key, values)
			}
			delete(want, key)
		}
	}
	if len(want) != 0 {
		t.Fatalf("actor token fields missing: %v", want)
	}
}

func nativeCheckMount(t *testing.T, name, wantDev, wantIno string) {
	t.Helper()
	root := nativeStat(t, "/")
	parent := nativeStat(t, filepath.Dir(nativePath))
	proc := nativeStat(t, "/proc")
	leaf := nativeStat(t, nativePath)
	dev := unix.Mkdev(leaf.Dev_major, leaf.Dev_minor)
	if strconv.FormatUint(dev, 10) != wantDev || strconv.FormatUint(leaf.Ino, 10) != wantIno ||
		dev != unix.Mkdev(root.Dev_major, root.Dev_minor) || dev != unix.Mkdev(parent.Dev_major, parent.Dev_minor) ||
		leaf.Mode != unix.S_IFREG|0440 || leaf.Uid != 0 || leaf.Gid != nativeGID || leaf.Nlink != 1 {
		t.Fatal("slot is not the exact same-device staged file under the fixture root")
	}
	if leaf.Mnt_id == parent.Mnt_id || leaf.Mnt_id == root.Mnt_id || (root.Mnt_id != parent.Mnt_id) != (name == "wrong_parent") {
		t.Fatal("did not observe the intended bind/parent mount topology")
	}
	var fs unix.Statfs_t
	nativeMust(t, unix.Statfs(nativePath, &fs))
	if fs.Type != unix.EXT4_SUPER_MAGIC || (fs.Flags&unix.ST_RDONLY != 0) != (name != "writable_bind") {
		t.Fatal("did not observe the intended per-mount read-only state")
	}
	info, err := os.ReadFile("/proc/self/mountinfo")
	nativeMust(t, err)
	id, procID := strconv.FormatUint(leaf.Mnt_id, 10), strconv.FormatUint(proc.Mnt_id, 10)
	var rows, procRows int
	for line := range strings.SplitSeq(string(info), "\n") {
		before, after, _ := strings.Cut(line, " - ")
		fields := strings.Split(before, " ")
		if fields[0] == procID {
			procRows++
			if len(fields) < 6 || fields[1] != strconv.FormatUint(root.Mnt_id, 10) || fields[3] != "/" || fields[4] != "/proc" || !strings.HasPrefix(after, "proc ") {
				t.Fatal("procfs was not mounted at the expected root slot")
			}
		}
		if fields[0] != id {
			continue
		}
		rows++
		if len(fields) < 6 || fields[1] != strconv.FormatUint(parent.Mnt_id, 10) || !strings.HasSuffix(fields[3], "/"+nativeInput) || fields[4] != nativePath {
			t.Fatal("wrong kernel mount record for the tested file")
		}
		options := strings.Split(fields[5], ",")
		if slices.Contains(options, "ro") != (name != "writable_bind") || slices.Contains(options, "rw") != (name == "writable_bind") {
			t.Fatal("mountinfo does not show the intended per-mount read-only flag")
		}
		var shared bool
		for _, field := range fields[6:] {
			switch tag, _, _ := strings.Cut(field, ":"); tag {
			case "shared":
				shared = true
			case "master", "propagate_from", "unbindable":
				t.Fatalf("unexpected propagation %q", tag)
			}
		}
		if shared != (name == "shared_bind") {
			t.Fatal("did not observe the intended private/shared propagation")
		}
	}
	if rows != 1 || procRows != 1 {
		t.Fatalf("expected distinct mount records for file and procfs, got %d and %d", rows, procRows)
	}
	n, aclErr := unix.Getxattr(nativePath, "system.posix_acl_access", nil)
	if name == "access_acl" {
		if aclErr != nil || n <= 0 {
			t.Fatalf("named-user ACL is not visible on the actor mount: %v", aclErr)
		}
	} else if !errors.Is(aclErr, unix.ENODATA) {
		t.Fatalf("expected no access ACL on the actor mount: %v", aclErr)
	}
}

func nativeStat(t *testing.T, path string) unix.Statx_t {
	t.Helper()
	var st unix.Statx_t
	const mask = unix.STATX_BASIC_STATS | unix.STATX_MNT_ID
	nativeMust(t, unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, mask, &st))
	if st.Mask&mask != mask {
		t.Fatalf("kernel did not report basic stats and mount ID for %s", path)
	}
	return st
}

func nativeGrantACL(t *testing.T, path string) {
	t.Helper()
	// A real named-user grant with an identical 0440 mode and a read mask.
	acl := binary.LittleEndian.AppendUint32(nil, 2)
	for _, e := range []struct {
		tag, perm uint16
		id        uint32
	}{{1, 4, ^uint32(0)}, {2, 4, nativeUID + 1}, {4, 4, ^uint32(0)}, {16, 4, ^uint32(0)}, {32, 0, ^uint32(0)}} {
		acl = binary.LittleEndian.AppendUint16(acl, e.tag)
		acl = binary.LittleEndian.AppendUint16(acl, e.perm)
		acl = binary.LittleEndian.AppendUint32(acl, e.id)
	}
	nativeMust(t, unix.Setxattr(path, "system.posix_acl_access", acl, 0))
}

func nativeCheckAccounts(t *testing.T) {
	t.Helper()
	for path, ids := range map[string][]string{
		"/etc/passwd": {strconv.Itoa(nativeUID), strconv.Itoa(nativeUID + 1)},
		"/etc/group":  {strconv.Itoa(nativeGID), strconv.Itoa(nativeExtra)},
	} {
		b, err := os.ReadFile(path)
		nativeMust(t, err)
		for line := range strings.SplitSeq(string(b), "\n") {
			fields := strings.SplitN(line, ":", 4)
			if len(fields) >= 3 && slices.Contains(ids, fields[2]) {
				t.Fatal("fixture ID is assigned to a system account")
			}
		}
	}
}

func requireNativeOptIn(t *testing.T) {
	t.Helper()
	if !slices.Contains(os.Environ(), nativeOptIn) {
		t.Fatal("enable only in a dedicated protected native Linux run")
	}
}

func nativeMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
