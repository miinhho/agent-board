//go:build vault_linux_fixture

package vault

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

const (
	fixtureOwner     = 27101
	fixtureCustodian = 27102
	fixtureDaemonUID = 27103
	fixtureUnrelated = 27104
	fixtureReaderGID = 27109
	fixtureBundle    = "bundle/rotation/vault.age"
	fixtureIdentity  = "identity/key.txt"
)

var linuxFixtureActor = flag.Bool("vault-linux-fixture-actor", false, "internal test subprocess")

var fixtureCustody = LinuxCustody{
	ProvisionerUID: fixtureOwner, CustodianUID: fixtureCustodian, DaemonUID: fixtureDaemonUID, DaemonGID: fixtureReaderGID,
}

type linuxFixtureRequest struct {
	Action   string
	Path     string
	Bundle   string
	Identity string
	Mount    LinuxVaultMount
	UID      int
	GID      int
	Payload  []byte
	Binding  Binding
	Pause    bool
}

type linuxFixtureReply struct {
	Result     string
	Generation uint64
	PID        int
}

type linuxRealFixture struct {
	scratch string
	dir     string
	root    *os.File
	proc    *os.File
	mount   LinuxVaultMount
	binary  string
}

func TestLinuxVaultRealFixture(t *testing.T) {
	f := newLinuxRealFixture(t)
	identity := newIdentity(t)
	f.create(t, fixtureOwner, fixtureBundle, encryptFixture(t, []byte(validJSON), identity.Recipient()))
	f.create(t, fixtureCustodian, fixtureIdentity, []byte(identity.String()))
	f.expect(t, fixtureDaemonUID, fixtureReaderGID, f.read(), linuxFixtureReply{Result: "ok", Generation: 17})

	t.Run("actual account permissions", func(t *testing.T) {
		for _, action := range []string{"write", "rename", "unlink", "chmod"} {
			f.expect(t, fixtureDaemonUID, fixtureReaderGID, linuxFixtureRequest{Action: action, Path: f.path(fixtureBundle)}, linuxFixtureReply{Result: "denied"})
		}
		for _, uid := range []int{fixtureOwner, fixtureUnrelated} {
			f.expect(t, uid, uid, linuxFixtureRequest{Action: "open", Path: f.path(fixtureIdentity)}, linuxFixtureReply{Result: "denied"})
		}
	})

	t.Run("ACL visibility and rejection", func(t *testing.T) {
		clean := linuxFixtureRequest{Action: "access-acl", Path: f.path(fixtureBundle)}
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, clean, linuxFixtureReply{Result: "absent"})
		for _, variant := range []struct {
			name, attribute, path, grant, clear string
		}{
			{"access", "access-acl", fixtureBundle, "u:27104:r--", "-b"},
			{"default", "default-acl", "bundle/rotation", "d:u:27104:--x", "-k"},
		} {
			t.Run(variant.name, func(t *testing.T) {
				path := f.path(variant.path)
				probe := linuxFixtureRequest{Action: variant.attribute, Path: path}
				f.expect(t, fixtureDaemonUID, fixtureReaderGID, probe, linuxFixtureReply{Result: "absent"})
				fixtureCommand(t, "setfacl", "-m", variant.grant, path)
				t.Cleanup(func() { fixtureCommand(t, "setfacl", variant.clear, path) })
				f.expect(t, fixtureDaemonUID, fixtureReaderGID, probe, linuxFixtureReply{Result: "present"})
				f.expect(t, fixtureDaemonUID, fixtureReaderGID, f.read(), linuxFixtureReply{Result: "custody"})
				if variant.attribute == "default-acl" {
					const inherited = "bundle/rotation/inherited.age"
					f.create(t, fixtureOwner, inherited, encryptFixture(t, []byte(validJSON), identity.Recipient()))
					f.expect(t, fixtureDaemonUID, fixtureReaderGID, linuxFixtureRequest{Action: "access-acl", Path: f.path(inherited)}, linuxFixtureReply{Result: "present"})
					fixtureCommand(t, "setfacl", "-k", path)
					request := f.read()
					request.Bundle = inherited
					f.expect(t, fixtureDaemonUID, fixtureReaderGID, request, linuxFixtureReply{Result: "custody"})
				}
			})
		}
	})

	t.Run("reject aliases and writable parents", func(t *testing.T) {
		alias := f.path("bundle/rotation/alias.age")
		fixtureOK(t, os.Link(f.path(fixtureBundle), alias))
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, f.read(), linuxFixtureReply{Result: "custody"})
		fixtureOK(t, os.Remove(alias))
		fixtureOK(t, os.Symlink("vault.age", alias))
		request := f.read()
		request.Bundle = "bundle/rotation/alias.age"
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, request, linuxFixtureReply{Result: "custody"})
		fixtureOK(t, os.Remove(alias))
		fixtureOK(t, unix.Mkfifo(alias, 0640))
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, request, linuxFixtureReply{Result: "custody"})
		fixtureOK(t, os.Remove(alias))
		parent := f.path("bundle/rotation")
		fixtureOK(t, os.Chmod(parent, 0730))
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, f.read(), linuxFixtureReply{Result: "custody"})
		fixtureOK(t, os.Chmod(parent, 0710))
	})

	t.Run("no key or scope fallback", func(t *testing.T) {
		f.create(t, fixtureCustodian, "identity/wrong.txt", []byte(newIdentity(t).String()))
		request := f.read()
		request.Identity = "identity/wrong.txt"
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, request, linuxFixtureReply{Result: "unlock"})
		request = f.read()
		request.Binding.ScopeID = "unrelated-deployment"
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, request, linuxFixtureReply{Result: "binding"})
		request = f.read()
		request.Action = "missing-proc"
		f.expect(t, fixtureDaemonUID, fixtureReaderGID, request, linuxFixtureReply{Result: "custody"})
	})

	t.Run("real mount substitutions fail before opening data", func(t *testing.T) {
		for _, fs := range []string{"bind", "tmpfs"} {
			t.Run(fs, func(t *testing.T) {
				const canary = "canary.age"
				hit := f.path("bundle/" + fs)
				fixtureOK(t, os.Mkdir(hit, 0755))
				if fs == "bind" {
					f.create(t, fixtureOwner, "bundle/rotation/"+canary, encryptFixture(t, []byte(validJSON), identity.Recipient()))
					fixtureOK(t, unix.Mount(f.path("bundle/rotation"), hit, "", unix.MS_BIND, ""))
				} else {
					fixtureOK(t, unix.Mount("vault-fixture", hit, "tmpfs", unix.MS_NODEV|unix.MS_NOSUID, "size=64k"))
				}
				t.Cleanup(func() { fixtureOK(t, unix.Unmount(hit, 0)) })
				if fs == "tmpfs" {
					fixtureOK(t, os.Chown(hit, fixtureOwner, fixtureReaderGID))
					fixtureOK(t, os.Chmod(hit, 0710))
					f.create(t, fixtureOwner, "bundle/tmpfs/"+canary, encryptFixture(t, []byte(validJSON), identity.Recipient()))
				}
				request := f.read()
				request.Bundle = "bundle/" + fs + "/" + canary
				result, trace := f.run(t, fixtureDaemonUID, fixtureReaderGID, request, nil, true)
				if result.Result != "custody" || !strings.Contains(trace, "EXDEV") || strings.Contains(trace, canary) {
					t.Fatal("mount did not stop at the kernel boundary before opening the decoy")
				}
			})
		}
	})

	t.Run("ignore substituted ambient proc mount", func(t *testing.T) {
		request := f.read()
		request.Pause = true
		result, trace := f.run(t, fixtureDaemonUID, fixtureReaderGID, request, func(pid int) {
			// Only the actor's private mount namespace sees the substitute.
			// The tracer remains able to observe the actor from outside it.
			ns := fmt.Sprintf("/proc/%d/ns/mnt", pid)
			fixtureCommand(t, "nsenter", "--mount="+ns, "--", "mount", "-t", "tmpfs", "-o", "nodev,nosuid,size=64k", "vault-fixture", "/proc")
		}, true)
		if result != (linuxFixtureReply{Result: "ok", Generation: 17}) || strings.Contains(trace, `"/proc`) {
			t.Fatal("reader used the ambient proc mount instead of its trusted descriptor")
		}
	})

	t.Run("descriptor identity across exchange versus replacement", func(t *testing.T) {
		candidate := f.path("bundle/rotation/candidate.age")
		payload := encryptFixture(t, []byte(strings.Replace(validJSON, `"generation":17`, `"generation":18`, 1)), identity.Recipient())
		f.create(t, fixtureOwner, "bundle/rotation/candidate.age", payload)
		request := f.read()
		request.Action = "pin"
		result, _ := f.run(t, fixtureDaemonUID, fixtureReaderGID, request, func(int) {
			fixtureOK(t, unix.Renameat2(unix.AT_FDCWD, f.path(fixtureBundle), unix.AT_FDCWD, candidate, unix.RENAME_EXCHANGE))
		}, false)
		if result != (linuxFixtureReply{Result: "ok", Generation: 17}) {
			t.Fatal("rename exchange did not preserve the pinned generation")
		}
		result, _ = f.run(t, fixtureDaemonUID, fixtureReaderGID, request, func(int) {
			fixtureOK(t, os.Rename(candidate, f.path(fixtureBundle)))
		}, false)
		if result.Result != "custody" {
			t.Fatal("zero-link inode was decoded or silently reopened by pathname")
		}
	})
}

func newLinuxRealFixture(t *testing.T) *linuxRealFixture {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Fatal("requires a privileged fixture supervisor in a disposable private mount namespace")
	}
	self, err := os.Readlink("/proc/self/ns/mnt")
	fixtureOK(t, err)
	init, err := os.Readlink("/proc/1/ns/mnt")
	fixtureOK(t, err)
	info, err := os.ReadFile("/proc/self/mountinfo")
	fixtureOK(t, err)
	if self == init || bytes.Contains(info, []byte(" shared:")) {
		t.Fatal("refusing to mount fixtures outside a private mount namespace")
	}
	// Do not reuse a system UID/group in this privileged test.
	for path, ids := range map[string][]int{
		"/etc/passwd": {fixtureOwner, fixtureCustodian, fixtureDaemonUID, fixtureUnrelated},
		"/etc/group":  {fixtureOwner, fixtureCustodian, fixtureDaemonUID, fixtureUnrelated, fixtureReaderGID},
	} {
		entries, err := os.ReadFile(path)
		fixtureOK(t, err)
		for line := range strings.SplitSeq(string(entries), "\n") {
			parts := strings.SplitN(line, ":", 4)
			if len(parts) >= 3 {
				id, err := strconv.Atoi(parts[2])
				if err == nil {
					for _, reserved := range ids {
						if id == reserved {
							t.Fatal("test principal collides with a system account")
						}
					}
				}
			}
		}
	}
	t.Logf("fixture kernel %s/%s", strings.TrimSpace(string(fixtureCommand(t, "uname", "-r"))), runtime.GOARCH)
	scratch, err := os.MkdirTemp("/tmp", "agent-board-vault-fixture-")
	fixtureOK(t, err)
	t.Cleanup(func() { fixtureOK(t, os.RemoveAll(scratch)) })
	fixtureOK(t, os.Chmod(scratch, 0755))
	original, err := os.Executable()
	fixtureOK(t, err)
	binary := filepath.Join(scratch, "vault-test")
	data, err := os.ReadFile(original)
	fixtureOK(t, err)
	fixtureOK(t, os.WriteFile(binary, data, 0755))
	image := filepath.Join(scratch, "local.ext4")
	disk, err := os.OpenFile(image, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	fixtureOK(t, err)
	sizeErr := disk.Truncate(32 << 20)
	closeErr := disk.Close()
	fixtureOK(t, errors.Join(sizeErr, closeErr))
	fixtureCommand(t, "mkfs.ext4", "-q", "-F", image)
	dir := filepath.Join(scratch, "ext4")
	fixtureOK(t, os.Mkdir(dir, 0755))
	fixtureCommand(t, "mount", "-t", "ext4", "-o", "loop,acl,nosuid,nodev", image, dir)
	t.Cleanup(func() { fixtureOK(t, unix.Unmount(dir, 0)) })
	root, err := unix.Open(dir, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	fixtureOK(t, err)
	rootFile := os.NewFile(uintptr(root), "fixture ext4")
	t.Cleanup(func() { fixtureOK(t, rootFile.Close()) })
	stat, err := statLinuxFD(root)
	fixtureOK(t, err)
	ctx, err := unix.Fsopen("proc", unix.FSOPEN_CLOEXEC)
	fixtureOK(t, err)
	defer closeLinuxFD(ctx)
	fixtureOK(t, unix.FsconfigCreate(ctx))
	proc, err := unix.Fsmount(ctx, unix.FSMOUNT_CLOEXEC, unix.MOUNT_ATTR_NODEV|unix.MOUNT_ATTR_NOSUID|unix.MOUNT_ATTR_NOEXEC)
	fixtureOK(t, err)
	procFile := os.NewFile(uintptr(proc), "fixture detached procfs")
	t.Cleanup(func() { fixtureOK(t, procFile.Close()) })
	for name, uid := range map[string]int{"bundle": fixtureOwner, "identity": fixtureCustodian} {
		path := filepath.Join(dir, name)
		fixtureOK(t, os.Mkdir(path, 0700))
		fixtureOK(t, os.Chown(path, uid, fixtureReaderGID))
		fixtureOK(t, os.Chmod(path, 0710))
	}
	rotation := filepath.Join(dir, "bundle", "rotation")
	fixtureOK(t, os.Mkdir(rotation, 0700))
	fixtureOK(t, os.Chown(rotation, fixtureOwner, fixtureReaderGID))
	fixtureOK(t, os.Chmod(rotation, 0710))
	return &linuxRealFixture{scratch: scratch, dir: dir, root: rootFile, proc: procFile, binary: binary,
		mount: LinuxVaultMount{ID: stat.Mnt_id, Major: stat.Dev_major, Minor: stat.Dev_minor}}
}

func (f *linuxRealFixture) read() linuxFixtureRequest {
	return linuxFixtureRequest{Action: "read", Bundle: fixtureBundle, Identity: fixtureIdentity, Binding: binding()}
}

func (f *linuxRealFixture) path(name string) string { return filepath.Join(f.dir, name) }

func (f *linuxRealFixture) create(t *testing.T, actor int, name string, payload []byte) {
	t.Helper()
	path := f.path(name)
	f.expect(t, actor, actor, linuxFixtureRequest{Action: "create", Path: path, Payload: payload}, linuxFixtureReply{Result: "ok"})
	fixtureOK(t, os.Chown(path, actor, fixtureReaderGID))
	fixtureOK(t, os.Chmod(path, 0640))
}

func (f *linuxRealFixture) expect(t *testing.T, uid, gid int, request linuxFixtureRequest, want linuxFixtureReply) {
	t.Helper()
	got, _ := f.run(t, uid, gid, request, nil, false)
	if got != want {
		t.Fatalf("%s: outcome %+v, want %+v", request.Action, got, want)
	}
}

func (f *linuxRealFixture) run(t *testing.T, uid, gid int, request linuxFixtureRequest, afterReady func(int), trace bool) (linuxFixtureReply, string) {
	t.Helper()
	request.UID, request.GID, request.Mount = uid, gid, f.mount
	args := []string{"setpriv", "--reuid=" + strconv.Itoa(uid), "--regid=" + strconv.Itoa(gid), "--clear-groups",
		"--no-new-privs", "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all", f.binary,
		"-test.run=^TestLinuxVaultFixtureActor$", "-vault-linux-fixture-actor"}
	if request.Pause {
		args = append([]string{"unshare", "--mount", "--propagation", "private", "--"}, args...)
	}
	tracePath := filepath.Join(f.scratch, "trace")
	if trace {
		args = append([]string{"strace", "-q", "-f", "-s", "256", "-e", "trace=openat,openat2,readlinkat,statx,fstatfs,write", "-o", tracePath}, args...)
	}
	cmd := exec.Command(args[0], args[1:]...)
	cmd.ExtraFiles = []*os.File{f.root, f.proc}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdin, err := cmd.StdinPipe()
	fixtureOK(t, err)
	stdout, err := cmd.StdoutPipe()
	fixtureOK(t, err)
	fixtureOK(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	enc, dec := json.NewEncoder(stdin), json.NewDecoder(stdout)
	fixtureOK(t, enc.Encode(request))
	var reply linuxFixtureReply
	fixtureOK(t, dec.Decode(&reply))
	if afterReady != nil {
		if reply.Result != "ready" || reply.PID <= 1 {
			t.Fatalf("actor could not establish test barrier: %s", reply.Result)
		}
		afterReady(reply.PID)
		fixtureOK(t, enc.Encode(true))
		fixtureOK(t, dec.Decode(&reply))
	}
	fixtureOK(t, stdin.Close())
	if err := cmd.Wait(); err != nil {
		t.Fatalf("fixture actor failed: %v: %s", err, stderr.String())
	}
	if !trace {
		return reply, ""
	}
	output, err := os.ReadFile(tracePath)
	fixtureOK(t, err)
	_, phase, found := strings.Cut(string(output), `"vault-reader-start\n"`)
	phase, _, ended := strings.Cut(phase, `"vault-reader-end\n"`)
	if !found || !ended {
		t.Fatal("missing observer delimiters for actual reader phase")
	}
	return reply, phase
}

func fixtureCommand(t *testing.T, name string, args ...string) []byte {
	t.Helper()
	output, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("fixture %s failed: %v: %s", name, err, output)
	}
	return output
}

func fixtureOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestLinuxVaultFixtureActor(t *testing.T) {
	if !*linuxFixtureActor {
		t.Skip("subprocess of TestLinuxVaultRealFixture")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	dec, enc := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var request linuxFixtureRequest
	fixtureOK(t, dec.Decode(&request))
	anchors := LinuxVaultAnchors{MountRootFD: 3, ProcRootFD: 4, Mount: request.Mount}
	proc, err := openLinuxProcSelf(anchors.ProcRootFD)
	fixtureOK(t, err)
	defer closeLinuxFD(proc)
	if !linuxDaemonCredentials(proc, LinuxCustody{DaemonUID: uint32(request.UID), DaemonGID: uint32(request.GID)}) || request.UID == 0 {
		t.Fatal("fixture actor did not receive its exact unprivileged credentials")
	}

	var reply linuxFixtureReply
	switch request.Action {
	case "read", "missing-proc":
		if request.Action == "missing-proc" {
			anchors.ProcRootFD = -1
		}
		if request.Pause {
			fixtureBarrier(t, dec, enc)
		}
		_, _ = fmt.Fprintln(os.Stderr, "vault-reader-start")
		snapshot, err := ReadLinuxLocalX25519(anchors, request.Bundle, request.Identity, fixtureCustody, request.Binding)
		_, _ = fmt.Fprintln(os.Stderr, "vault-reader-end")
		reply = linuxFixtureResult(snapshot, err)
	case "pin":
		reply = linuxFixtureReadAcrossRename(t, anchors, proc, request, dec, enc)
	case "access-acl", "default-acl":
		fd, err := unix.Open(request.Path, unix.O_PATH|unix.O_CLOEXEC, 0)
		fixtureOK(t, err)
		defer closeLinuxFD(fd)
		attribute := "system.posix_acl_access"
		if request.Action == "default-acl" {
			attribute = "system.posix_acl_default"
		}
		switch linuxACLErrno(fd, attribute) {
		case unix.ENODATA:
			reply.Result = "absent"
		case 0:
			reply.Result = "present"
		default:
			t.Fatal("kernel or policy does not support a pinned ACL query")
		}
	default:
		reply = linuxFixtureFilesystemAction(t, request)
	}
	fixtureOK(t, enc.Encode(reply))
}

func fixtureBarrier(t *testing.T, dec *json.Decoder, enc *json.Encoder) {
	t.Helper()
	fixtureOK(t, enc.Encode(linuxFixtureReply{Result: "ready", PID: os.Getpid()}))
	var proceed bool
	fixtureOK(t, dec.Decode(&proceed))
	if !proceed {
		t.Fatal("fixture supervisor did not release the actor")
	}
}

func linuxFixtureReadAcrossRename(t *testing.T, anchors LinuxVaultAnchors, proc int, request linuxFixtureRequest, dec *json.Decoder, enc *json.Encoder) linuxFixtureReply {
	t.Helper()
	if !linuxVaultMountValid(anchors, proc) {
		t.Fatal("invalid fixture volume")
	}
	fds, err := openLinuxConfined(proc, "fd", unix.O_PATH|unix.O_DIRECTORY)
	fixtureOK(t, err)
	defer closeLinuxFD(fds)
	cipher, err := pinLinuxVaultLeaf(anchors, linuxSelector(request.Bundle), fixtureOwner, fixtureReaderGID)
	fixtureOK(t, err)
	defer closeLinuxFD(cipher.fd)
	key, err := pinLinuxVaultLeaf(anchors, linuxSelector(request.Identity), fixtureCustodian, fixtureReaderGID)
	fixtureOK(t, err)
	defer closeLinuxFD(key.fd)
	fixtureBarrier(t, dec, enc)
	cipherFile, err := reopenLinuxLeaf(fds, cipher)
	if err != nil {
		return linuxFixtureResult(nil, err)
	}
	defer func() { fixtureOK(t, cipherFile.Close()) }()
	keyFile, err := reopenLinuxLeaf(fds, key)
	fixtureOK(t, err)
	defer func() { fixtureOK(t, keyFile.Close()) }()
	snapshot, err := ReadX25519(cipherFile, keyFile, request.Binding)
	return linuxFixtureResult(snapshot, err)
}

func linuxFixtureFilesystemAction(t *testing.T, request linuxFixtureRequest) linuxFixtureReply {
	t.Helper()
	var err error
	switch request.Action {
	case "create":
		err = os.WriteFile(request.Path, request.Payload, 0600)
	case "open", "write":
		mode := os.O_RDONLY
		if request.Action == "write" {
			mode = os.O_WRONLY
		}
		var file *os.File
		file, err = os.OpenFile(request.Path, mode, 0)
		if err == nil {
			fixtureOK(t, file.Close())
		}
	case "rename":
		err = os.Rename(request.Path, request.Path+".moved")
	case "unlink":
		err = os.Remove(request.Path)
	case "chmod":
		err = os.Chmod(request.Path, 0644)
	default:
		t.Fatalf("unknown fixture action %q", request.Action)
	}
	if errors.Is(err, unix.EACCES) || errors.Is(err, unix.EPERM) {
		return linuxFixtureReply{Result: "denied"}
	}
	fixtureOK(t, err)
	return linuxFixtureReply{Result: "ok"}
}

func linuxFixtureResult(snapshot *Snapshot, err error) linuxFixtureReply {
	switch {
	case err == nil && snapshot != nil:
		return linuxFixtureReply{Result: "ok", Generation: snapshot.Metadata().Generation}
	case snapshot != nil:
		return linuxFixtureReply{Result: "unexpected snapshot"}
	case errors.Is(err, ErrLinuxCustody):
		return linuxFixtureReply{Result: "custody"}
	case errors.Is(err, ErrUnlock):
		return linuxFixtureReply{Result: "unlock"}
	case errors.Is(err, ErrBindingMismatch):
		return linuxFixtureReply{Result: "binding"}
	default:
		return linuxFixtureReply{Result: "unexpected error"}
	}
}
