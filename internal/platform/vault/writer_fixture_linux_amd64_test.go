//go:build vault_linux_fixture && vault_linux_writer_fixture

package vault

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"filippo.io/age"
	"golang.org/x/sys/unix"
)

const (
	writerFixtureControl            = "writer-control"
	writerFixtureStage              = "writer-stage"
	writerFixtureKeyStage           = "custody-stage"
	writerFixtureSocketDir          = "custody-connection"
	writerFixtureSocket             = writerFixtureSocketDir + "/approval.sock"
	writerFixtureDeployment EntryID = "b599ca93437b4ca19c8843bdfa4defc1"
	writerFixturePassword   EntryID = "57507ede4151bb7ad045b9308a20aa1a"
	writerFixtureReplyFD            = 5
)

var (
	writerFixtureApproved = flag.Bool("vault-linux-writer-fixture-approved", false, "authorized disposable Linux writer gate")
	writerFixtureActor    = flag.String("vault-linux-writer-fixture-actor", "", "internal writer actor role")
)

var writerFixtureBinding = Binding{ScopeID: "native-writer-fixture", Roles: []string{"inbox"}}

type writerFixtureRequest struct {
	Action      string
	Socket      string
	Identity    EntryID
	Recipient   string
	Enrollment  VaultEnrollment
	Replacement VaultEnrollment
	Intent      VaultIntent
	Original    VaultRevision
	Fault       string
}

type writerFixtureReply struct {
	Result     string
	Identity   EntryID
	Recipient  string
	Enrollment VaultEnrollment
	Intent     VaultIntent
	Revision   VaultRevision
	Selection  VaultSelection
}

type nativeWriterActor struct {
	cmd     *exec.Cmd
	input   io.WriteCloser
	reply   *os.File
	encoder *json.Encoder
	decoder *json.Decoder
	stopped bool
}

func TestLinuxVaultWriterRealFixture(t *testing.T) {
	if !*writerFixtureApproved {
		t.Skip("requires the protected disposable writer qualification gate")
	}
	// Reuse #210's namespace guard, real local ext4, detached procfs and
	// synthetic UNIX identities. Only this fixture parent ever runs as root.
	f := newLinuxRealFixture(t)
	root, err := openLinuxConfined(int(f.root.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY)
	fixtureOK(t, err)
	readableRoot := os.NewFile(uintptr(root), "fixture readable root")
	t.Cleanup(func() { fixtureOK(t, readableRoot.Close()) })

	for name, spec := range map[string]struct {
		uid, gid int
		mode     uint32
	}{
		writerFixtureControl:  {fixtureOwner, fixtureReaderGID, 0700},
		writerFixtureStage:    {fixtureOwner, fixtureReaderGID, 02700},
		writerFixtureKeyStage: {fixtureCustodian, fixtureReaderGID, 02700},
		// Dedicated maintenance GID only, not the daemon read group.
		writerFixtureSocketDir: {fixtureCustodian, fixtureOwner, 02710},
	} {
		fixtureOK(t, os.Mkdir(f.path(name), 0700))
		fixtureOK(t, os.Chown(f.path(name), spec.uid, spec.gid))
		fixtureOK(t, unix.Chmod(f.path(name), spec.mode))
	}
	// The same named root checked by the real reader is used by the writer;
	// there is no setgid on the configuration's selected directories.
	fixtureOK(t, unix.Chmod(f.path("bundle"), 0750))
	fixtureOK(t, unix.Chmod(f.path("identity"), 0750))

	observer, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	fixtureOK(t, err)
	t.Cleanup(func() { closeLinuxFD(observer) })
	writerStage := watchWriterMoves(t, observer, f.path(writerFixtureStage))
	keyStage := watchWriterMoves(t, observer, f.path(writerFixtureKeyStage))
	bundleRoot := watchWriterMoves(t, observer, f.path("bundle"))
	identityRoot := watchWriterMoves(t, observer, f.path("identity"))
	maintenance := writerFixtureRequest{Socket: f.path(writerFixtureSocket)}
	custodian := f.startWriterActor(t, readableRoot, "custodian", fixtureCustodian)
	key := custodian.call(t, maintenance, "ok")
	maintenance.Identity, maintenance.Recipient = key.Identity, key.Recipient
	keyPath := "identity/" + identityName(key.Identity)
	bundle := func(e VaultEnrollment, r VaultRevision) string { return LinuxVaultBundleSelector("bundle", e, r) }

	var writer *nativeWriterActor
	var location VaultEnrollment
	var first VaultIntent
	suite := t
	t.Run("staging_provenance_and_real_account_dac", func(t *testing.T) {
		writer = f.startWriterActor(suite, readableRoot, "writer", fixtureOwner)
		open := maintenance
		open.Action = "install"
		writer.call(t, open, "ok")
		writer.call(t, writerFixtureRequest{Action: "recover"}, "ok")
		location = writer.call(t, writerFixtureRequest{Action: "enroll"}, "ok").Enrollment
		parent := "bundle/" + string(location.Location)
		bundleLocation := watchWriterMoves(t, observer, f.path(parent))
		first = writer.call(t, writerFixtureRequest{Action: "prepare-init", Enrollment: location}, "ok").Intent
		writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "state")
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: first}, "ok")
		chosen := writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "ok").Revision
		if chosen != first.Proposed || chosen.Identity != key.Identity {
			t.Fatal("supervisor did not select the prepared pair")
		}

		moves := readWriterMoves(t, observer)
		moves.assert(t, keyStage, identityRoot, identityName(key.Identity), false)
		moves.assert(t, writerStage, bundleRoot, string(location.Location), true)
		moves.assert(t, writerStage, bundleLocation, bundleName(chosen.ID), false)
		f.assertWriterObject(t, writerFixtureStage, fixtureOwner, unix.S_IFDIR|unix.S_ISGID|0700)
		f.assertWriterObject(t, writerFixtureKeyStage, fixtureCustodian, unix.S_IFDIR|unix.S_ISGID|0700)
		f.assertWriterObject(t, parent, fixtureOwner, unix.S_IFDIR|0750)
		f.assertWriterObject(t, keyPath, fixtureCustodian, unix.S_IFREG|0640)
		f.assertWriterObject(t, bundle(location, chosen), fixtureOwner, unix.S_IFREG|0640)
		for _, name := range []string{writerFixtureStage, writerFixtureKeyStage} {
			children, err := os.ReadDir(f.path(name))
			fixtureOK(t, err)
			if len(children) != 0 {
				t.Fatal("staging did not remove promoted names")
			}
			f.expect(t, fixtureDaemonUID, fixtureReaderGID, linuxFixtureRequest{Action: "open", Path: f.path(name)}, linuxFixtureReply{Result: "denied"})
		}
		for _, uid := range []int{fixtureOwner, fixtureUnrelated} {
			f.expect(t, uid, uid, linuxFixtureRequest{Action: "open", Path: f.path(keyPath)}, linuxFixtureReply{Result: "denied"})
		}
		f.assertWriterDaemon(t, bundle(location, chosen), keyPath, chosen.Generation)
		for _, input := range []string{bundle(location, chosen), keyPath} {
			for _, action := range []string{"write", "rename", "unlink", "chmod"} {
				f.expect(t, fixtureDaemonUID, fixtureReaderGID, linuxFixtureRequest{Action: action, Path: f.path(input)}, linuxFixtureReply{Result: "denied"})
			}
		}
	})
	if t.Failed() {
		return
	}

	restart := func(t *testing.T) {
		t.Helper()
		writer.kill()
		writer = f.startWriterActor(suite, readableRoot, "writer", fixtureOwner)
		open := maintenance
		open.Action = "open"
		writer.call(t, open, "ok")
		writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "state")
	}
	t.Run("reservation_failure_and_durable_cancel", func(t *testing.T) {
		unused := writer.call(t, writerFixtureRequest{Action: "new-location"}, "ok").Enrollment
		candidate := writer.call(t, writerFixtureRequest{Action: "prepare-set", Enrollment: location, Original: first.Proposed}, "ok").Intent
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: candidate, Fault: "reservation"}, "indeterminate")
		if settled := writer.call(t, writerFixtureRequest{Action: "reconcile", Intent: candidate}, "ok"); settled.Selection != VaultOriginalSelected {
			t.Fatal("failed reservation changed current")
		}
		writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "state")
		restart(t)
		writer.call(t, writerFixtureRequest{Action: "relocate", Enrollment: location, Replacement: unused}, "conflict")
		writer.call(t, writerFixtureRequest{Action: "resume", Intent: candidate, Fault: "reservation"}, "indeterminate")
		if settled := writer.call(t, writerFixtureRequest{Action: "reconcile", Intent: candidate}, "ok"); settled.Selection != VaultOriginalSelected {
			t.Fatal("resume changed current before the fresh reservation barrier")
		}
		restart(t)
		writer.call(t, writerFixtureRequest{Action: "cancel", Intent: candidate}, "ok")
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: candidate}, "conflict")
		if chosen := writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "ok"); chosen.Revision != first.Proposed {
			t.Fatal("exact cancel did not keep the original selection")
		}
	})
	if t.Failed() {
		return
	}

	t.Run("final_barrier_failure_and_exact_epoch_recovery", func(t *testing.T) {
		candidate := writer.call(t, writerFixtureRequest{Action: "prepare-set", Enrollment: location, Original: first.Proposed}, "ok").Intent
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: candidate, Fault: "final-admission"}, "indeterminate")
		if settled := writer.call(t, writerFixtureRequest{Action: "reconcile", Intent: candidate}, "ok"); settled.Selection != VaultProposedSelected {
			t.Fatal("visible proposal was not available for exact reconciliation")
		}
		writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "state")
		other := f.startWriterActor(t, readableRoot, "contender", fixtureOwner)
		other.call(t, writerFixtureRequest{}, "busy")
		other.kill()
		restart(t)
		writer.call(t, writerFixtureRequest{Action: "prepare-set", Enrollment: location, Original: candidate.Proposed}, "state")
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: first}, "conflict")
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: candidate}, "ok")
		got := writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "ok").Revision
		if got != candidate.Proposed {
			t.Fatal("wrong startup revision after exact recovery")
		}
		f.assertWriterDaemon(t, bundle(location, got), keyPath, got.Generation)
	})
}

func (f *linuxRealFixture) assertWriterDaemon(t *testing.T, bundle, key string, generation uint64) {
	t.Helper()
	f.expect(t, fixtureDaemonUID, fixtureReaderGID, linuxFixtureRequest{Action: "read", Bundle: bundle, Identity: key, Binding: writerFixtureBinding}, linuxFixtureReply{Result: "ok", Generation: generation})
}

func (f *linuxRealFixture) assertWriterObject(t *testing.T, name string, owner uint32, mode uint32) {
	t.Helper()
	var st unix.Statx_t
	fixtureOK(t, unix.Statx(int(f.root.Fd()), name, unix.AT_SYMLINK_NOFOLLOW, writerStatFields, &st))
	if st.Mask&writerStatFields != writerStatFields || !f.mount.matches(st) || st.Uid != owner || st.Gid != fixtureReaderGID || uint32(st.Mode) != mode || (mode&unix.S_IFMT == unix.S_IFREG && st.Nlink != 1) {
		t.Fatalf("%s has unexpected persisted mount, UID/GID, type/mode or link count: uid %d gid %d mode %#o nlink %d", name, st.Uid, st.Gid, st.Mode, st.Nlink)
	}
}

func (f *linuxRealFixture) startWriterActor(t *testing.T, root *os.File, role string, uid int) *nativeWriterActor {
	t.Helper()
	args := linuxFixtureActorArgs(f.binary, uid, uid)
	args = append(args[:len(args)-2], "-test.run=^TestLinuxVaultWriterFixtureActor$", "-vault-linux-writer-fixture-actor="+role)
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...)
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C"}
	cmd.ExtraFiles = []*os.File{root, f.proc}
	return startWriterFixtureActor(t, cmd, os.Stderr)
}

func startWriterFixtureActor(t *testing.T, cmd *exec.Cmd, diagnostics io.Writer) *nativeWriterActor {
	t.Helper()
	// Go test writes fatal diagnostics to stdout, even without -test.v.
	// Reserve a different pipe exclusively for the actor's JSON replies.
	cmd.Stdout, cmd.Stderr = diagnostics, diagnostics
	reply, childReply, err := os.Pipe()
	fixtureOK(t, err)
	defer closeWriterHandle(childReply)
	cmd.ExtraFiles = append(cmd.ExtraFiles, childReply)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		closeWriterHandle(reply)
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		closeWriterHandle(stdin)
		closeWriterHandle(reply)
		t.Fatal(err)
	}
	actor := &nativeWriterActor{cmd: cmd, input: stdin, reply: reply, encoder: json.NewEncoder(stdin), decoder: json.NewDecoder(reply)}
	t.Cleanup(actor.kill)
	return actor
}

func (a *nativeWriterActor) call(t *testing.T, req writerFixtureRequest, want string) writerFixtureReply {
	t.Helper()
	if err := a.encoder.Encode(req); err != nil {
		t.Fatalf("writer fixture request %q: %v", req.Action, err)
	}
	var result writerFixtureReply
	if err := a.decoder.Decode(&result); err != nil {
		t.Fatalf("writer fixture response to %q: %v", req.Action, err)
	}
	if result.Result != want {
		t.Fatalf("%s: %q, want %q", req.Action, result.Result, want)
	}
	return result
}

func (a *nativeWriterActor) kill() {
	if a.stopped {
		return
	}
	a.stopped = true
	_ = a.cmd.Process.Kill()
	_ = a.cmd.Wait()
	_ = a.input.Close()
	_ = a.reply.Close()
}

func TestLinuxVaultWriterActorKeepsFatalDiagnosticsOffReplyPipe(t *testing.T) {
	binary, err := os.Executable()
	fixtureOK(t, err)
	cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestLinuxVaultWriterFixtureActor$", "-vault-linux-writer-fixture-actor=invalid")
	cmd.ExtraFiles = []*os.File{nil, nil}
	var diagnostics bytes.Buffer
	actor := startWriterFixtureActor(t, cmd, &diagnostics)
	var reply writerFixtureReply
	if err := actor.decoder.Decode(&reply); err != io.EOF {
		t.Fatalf("expected no reply from failing actor, got %v", err)
	}
	actor.kill()
	if !strings.Contains(diagnostics.String(), "unexpected writer fixture actor") {
		t.Fatal("failing actor did not report its original diagnostic separately")
	}
}

func TestLinuxVaultWriterFixtureActor(t *testing.T) {
	role := *writerFixtureActor
	if role == "" {
		t.Skip("internal unprivileged supervisor subprocess")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	uid, stage := uint32(fixtureOwner), writerFixtureStage
	switch role {
	case "custodian":
		uid, stage = fixtureCustodian, writerFixtureKeyStage
	case "writer", "contender":
	default:
		t.Fatal("unexpected writer fixture actor")
	}
	proc, err := openLinuxProcSelf(4)
	fixtureOK(t, err)
	defer closeLinuxFD(proc)
	// Same credential/capability proof as #210, on the actor that runs
	// these filesystem operations, not on the privileged setup process.
	groups, err := unix.Getgroups()
	fixtureOK(t, err)
	if len(groups) != 0 || !linuxDaemonCredentials(proc, LinuxCustody{DaemonUID: uid, DaemonGID: uid}) {
		t.Fatal("writer actor lacks exact UID/GID, empty supplemental groups, no-new-privs or cleared capabilities")
	}
	_, _ = fmt.Fprintf(os.Stderr, "vault writer actor %s: uid=%d gid=%d supplementary=%v capabilities=0 no_new_privs=1\n", role, unix.Geteuid(), unix.Getegid(), groups)
	root := os.NewFile(3, "writer fixture root")
	defer closeWriterHandle(root)
	open := func(name string) *os.File {
		t.Helper()
		fd, err := openLinuxConfined(int(root.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY)
		fixtureOK(t, err)
		file := os.NewFile(uintptr(fd), "writer fixture directory")
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	var uname unix.Utsname
	fixtureOK(t, unix.Uname(&uname))
	profile := LinuxVaultWriteProfile{Root: root, Staging: open(stage), KernelRelease: unix.ByteSliceToString(uname.Release[:]),
		ProvisionerUID: fixtureOwner, CustodianUID: fixtureCustodian, DaemonGID: fixtureReaderGID}
	replyFile := os.NewFile(writerFixtureReplyFD, "writer fixture response")
	defer closeWriterHandle(replyFile)
	dec, enc := json.NewDecoder(os.Stdin), json.NewEncoder(replyFile)
	var boot writerFixtureRequest
	fixtureOK(t, dec.Decode(&boot))
	if role == "custodian" {
		runWriterFixtureCustodian(t, profile, open("identity"), boot.Socket, enc)
		return
	}
	control, bundles := open(writerFixtureControl), open("bundle")
	if role == "contender" {
		other, err := OpenLinuxVaultWriter(profile, control, bundles, writerFixtureBinding, nil, validateNativeWriterFixture)
		if other != nil {
			_ = other.Close()
		}
		fixtureOK(t, enc.Encode(writerFixtureReply{Result: writerFixtureResult(t, err)}))
		return
	}
	if boot.Action == "install" {
		fixtureOK(t, InstallLinuxVaultAuthority(profile, control, writerFixtureBinding))
	}
	conn, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: boot.Socket, Net: "unixpacket"})
	fixtureOK(t, err)
	defer closeWriterHandle(conn)
	fixtureOK(t, conn.SetDeadline(time.Now().Add(35*time.Second)))
	channel, err := OpenLinuxVaultCustodyChannel(profile, conn)
	fixtureOK(t, err)
	writer, err := OpenLinuxVaultWriter(profile, control, bundles, writerFixtureBinding, channel, validateNativeWriterFixture)
	fixtureOK(t, err)
	defer closeWriterHandle(writer)
	recipient, err := age.ParseX25519Recipient(boot.Recipient) //nolint:staticcheck // Native X25519 is the selected compatibility profile.
	fixtureOK(t, err)
	unlock := LinuxVaultUnlock{Recipient: recipient, Identity: boot.Identity}
	fixtureOK(t, enc.Encode(writerFixtureReply{Result: "ok"}))
	for {
		var request writerFixtureRequest
		if err := dec.Decode(&request); errors.Is(err, io.EOF) {
			return
		} else {
			fixtureOK(t, err)
		}
		reply, err := nativeWriterOperation(t, writer, unlock, request)
		reply.Result = writerFixtureResult(t, err)
		fixtureOK(t, enc.Encode(reply))
	}
}

func runWriterFixtureCustodian(t *testing.T, profile LinuxVaultWriteProfile, root *os.File, path string, enc *json.Encoder) {
	t.Helper()
	id, recipient, err := CreateLinuxVaultIdentity(profile, root)
	fixtureOK(t, err)
	listener, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
	fixtureOK(t, err)
	defer closeWriterHandle(listener)
	fixtureOK(t, os.Chmod(path, 0660))
	st, err := os.Lstat(path)
	fixtureOK(t, err)
	if unixStat, ok := st.Sys().(*syscall.Stat_t); !ok || unixStat.Uid != fixtureCustodian || unixStat.Gid != fixtureOwner {
		t.Fatal("custodian socket did not inherit the maintenance group")
	}
	fixtureOK(t, enc.Encode(writerFixtureReply{Result: "ok", Identity: id, Recipient: recipient.String()}))
	for {
		conn, err := listener.AcceptUnix()
		fixtureOK(t, err)
		fixtureOK(t, conn.SetDeadline(time.Now().Add(35*time.Second)))
		err = ServeLinuxVaultCustody(profile, root, conn, func(req LinuxVaultCustodyRequest) bool {
			return req.Scope == writerFixtureBinding.ScopeID && req.Intent.Enrollment.Deployment == writerFixtureDeployment && req.Intent.Proposed.Identity == id
		})
		_ = conn.Close()
		fixtureOK(t, err)
	}
}

func validateNativeWriterFixture(snapshot *Snapshot) error {
	raw, err := snapshot.Resolve(Ref{ID: writerFixturePassword, Type: DatabasePassword})
	defer clear(raw)
	if err != nil || len(raw) == 0 {
		return ErrInvalidSnapshot
	}
	return nil
}

func nativeWriterOperation(t *testing.T, w *LinuxVaultWriter, unlock LinuxVaultUnlock, r writerFixtureRequest) (reply writerFixtureReply, err error) {
	t.Helper()
	switch r.Action {
	case "enroll":
		reply.Enrollment, err = w.NewLocation(writerFixtureDeployment)
		if err == nil {
			err = w.Enroll(reply.Enrollment)
		}
	case "new-location":
		reply.Enrollment, err = w.NewLocation(writerFixtureDeployment)
	case "relocate":
		err = w.BeginRecovery(r.Enrollment, r.Replacement)
	case "prepare-init":
		reply.Intent, err = w.PrepareInit(r.Enrollment, map[EntryID]Entry{writerFixturePassword: {Type: DatabasePassword, Value: []byte("synthetic native initial")}}, unlock)
	case "prepare-set":
		reply.Intent, err = w.PrepareSet(r.Enrollment, r.Original, Ref{ID: writerFixturePassword, Type: DatabasePassword}, []byte("synthetic native update"), unlock)
	case "activate", "resume":
		if r.Fault != "" {
			st, e := writerStat(w.control.file)
			fixtureOK(t, e)
			remaining := 1
			switch r.Fault {
			case "reservation":
			case "final-admission":
				remaining = 2
			default:
				t.Fatal("unrecognized fixture failure site")
			}
			w.control.profile.beforeSync = func(dir *os.File) error {
				current, e := writerStat(dir)
				if e == nil && current.Ino == st.Ino && current.Mnt_id == st.Mnt_id {
					remaining--
					if remaining == 0 {
						return unix.EIO
					}
				}
				return e
			}
			defer func() { w.control.profile.beforeSync = nil }()
		}
		if r.Action == "resume" {
			err = w.ResumePublication(r.Intent, unlock)
		} else {
			err = w.Activate(r.Intent, unlock)
		}
	case "select":
		reply.Revision, err = w.ActiveRevision(r.Enrollment)
	case "reconcile":
		reply.Selection, err = w.Reconcile(r.Intent)
	case "cancel":
		err = w.CancelPublication(r.Intent, unlock)
	case "recover":
		var intent *VaultIntent
		if r.Intent != (VaultIntent{}) {
			intent = &r.Intent
		}
		err = w.RecoverAuthority(r.Enrollment, intent, unlock)
	default:
		t.Fatal("unrecognized writer fixture request")
	}
	return reply, err
}

func writerFixtureResult(t *testing.T, err error) string {
	t.Helper()
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrWriterIndeterminate):
		return "indeterminate"
	case errors.Is(err, ErrWriterState):
		return "state"
	case errors.Is(err, ErrWriterConflict):
		return "conflict"
	case errors.Is(err, ErrWriterBusy):
		return "busy"
	default:
		t.Fatalf("unexpected fixture writer error: %v", err)
		return ""
	}
}

type writerMove struct {
	watch        int
	mask, cookie uint32
	name         string
}
type writerMoves []writerMove

func watchWriterMoves(t *testing.T, fd int, name string) int {
	t.Helper()
	watch, err := unix.InotifyAddWatch(fd, name, unix.IN_MOVED_FROM|unix.IN_MOVED_TO|unix.IN_ONLYDIR)
	fixtureOK(t, err)
	return watch
}

func readWriterMoves(t *testing.T, fd int) writerMoves {
	t.Helper()
	var result writerMoves
	var data [8192]byte
	for {
		n, err := unix.Read(fd, data[:])
		if errors.Is(err, unix.EAGAIN) {
			return result
		}
		fixtureOK(t, err)
		if n == 0 {
			t.Fatal("inotify closed before observation")
		}
		for record := data[:n]; len(record) > 0; {
			if len(record) < unix.SizeofInotifyEvent {
				t.Fatal("short move record")
			}
			size := uint64(binary.NativeEndian.Uint32(record[12:])) + unix.SizeofInotifyEvent
			mask := binary.NativeEndian.Uint32(record[4:])
			if size > uint64(len(record)) || mask&unix.IN_Q_OVERFLOW != 0 {
				t.Fatal("invalid or incomplete move stream")
			}
			result = append(result, writerMove{watch: int(int32(binary.NativeEndian.Uint32(record))), mask: mask, cookie: binary.NativeEndian.Uint32(record[8:]), name: strings.TrimRight(string(record[unix.SizeofInotifyEvent:size]), "\x00")})
			record = record[size:]
		}
	}
}

func (moves writerMoves) assert(t *testing.T, source, target int, name string, directory bool) {
	t.Helper()
	for _, dest := range moves {
		if dest.watch != target || dest.name != name || dest.mask&unix.IN_MOVED_TO == 0 || dest.cookie == 0 || (dest.mask&unix.IN_ISDIR != 0) != directory {
			continue
		}
		for _, origin := range moves {
			if origin.watch == source && origin.mask&unix.IN_MOVED_FROM != 0 && origin.cookie == dest.cookie && (origin.mask&unix.IN_ISDIR != 0) == directory {
				return
			}
		}
	}
	t.Fatalf("%s was not promoted through its separate staging directory", name)
}
