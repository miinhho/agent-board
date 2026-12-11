//go:build vault_linux_fixture && vault_linux_writer_fixture && vault_linux_writer_pin_fixture

package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"testing"
	"time"

	"filippo.io/age"
	"golang.org/x/sys/unix"
)

var (
	writerPinFixtureApproved = flag.Bool("vault-linux-writer-pin-fixture-approved", false, "authorized disposable Linux launch-pin qualification")
	writerPinFixtureRole     = flag.String("vault-linux-writer-pin-fixture-actor", "", "internal launch-pin fixture actor")
)

func TestLinuxVaultWriterPinRealFixture(t *testing.T) {
	if !*writerPinFixtureApproved {
		t.Skip("requires the protected disposable writer pin qualification gate")
	}
	f := newLinuxRealFixture(t)
	rootFD, err := openLinuxConfined(int(f.root.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY)
	fixtureOK(t, err)
	root := os.NewFile(uintptr(rootFD), "fixture readable root")
	t.Cleanup(func() { fixtureOK(t, root.Close()) })
	for _, item := range []struct {
		path     string
		uid, gid int
		mode     uint32
	}{
		{writerFixtureControl, fixtureOwner, fixtureReaderGID, 0700},
		{writerFixtureStage, fixtureOwner, fixtureReaderGID, 02700},
		{writerFixtureKeyStage, fixtureCustodian, fixtureReaderGID, 02700},
		{writerFixtureSocketDir, fixtureCustodian, fixtureOwner, 02710},
	} {
		fixtureOK(t, os.Mkdir(f.path(item.path), 0700))
		fixtureOK(t, os.Chown(f.path(item.path), item.uid, item.gid))
		fixtureOK(t, unix.Chmod(f.path(item.path), item.mode))
	}
	fixtureOK(t, unix.Chmod(f.path("bundle"), 0750))
	fixtureOK(t, unix.Chmod(f.path("identity"), 0750))

	custodian := f.startWriterActor(t, root, "custodian", fixtureCustodian)
	boot := writerFixtureRequest{Socket: f.path(writerFixtureSocket)}
	key := custodian.call(t, boot, "ok")
	boot.Identity, boot.Recipient = key.Identity, key.Recipient
	keyPath := "identity/" + identityName(boot.Identity)
	var writer *nativeWriterActor
	var location VaultEnrollment
	var active VaultIntent
	open := func(leaf *testing.T, install bool) {
		leaf.Helper()
		writer = startNativePinActor(t, f, root, "writer", fixtureOwner)
		req := boot
		if install {
			req.Action = "install"
		}
		writer.call(leaf, req, "ok")
	}
	restart := func(t *testing.T) {
		t.Helper()
		writer.kill()
		open(t, false)
		writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "state")
	}
	assertSelected := func(t *testing.T, intent VaultIntent) {
		t.Helper()
		got := writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "ok").Revision
		if got != intent.Proposed {
			t.Fatal("writer selected a different revision, generation, or pin")
		}
		f.assertWriterDaemon(t, LinuxVaultBundleSelector("bundle", location, got), keyPath, got.Generation)
	}

	if !t.Run("distinct_accounts_pin_only_and_readable_maintenance", func(t *testing.T) {
		open(t, true)
		writer.call(t, writerFixtureRequest{Action: "recover"}, "ok")
		location = writer.call(t, writerFixtureRequest{Action: "enroll"}, "ok").Enrollment
		active = writer.call(t, writerFixtureRequest{Action: "prepare-init", Enrollment: location}, "ok").Intent
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: active}, "ok")
		f.expect(t, fixtureOwner, fixtureOwner, linuxFixtureRequest{Action: "open", Path: f.path(keyPath)}, linuxFixtureReply{Result: "denied"})
		writer.call(t, writerFixtureRequest{Action: "observe-wire", Intent: active}, "ok")
		t.Log("actual maintenance FD readable; exact pin-only reply carried no ancillary data")
		assertSelected(t, active)
	}) {
		return
	}

	if !t.Run("same_inode_identity_bytes_and_exact_recovery", func(t *testing.T) {
		proposal := writer.call(t, writerFixtureRequest{Action: "prepare-set", Enrollment: location, Original: active.Proposed}, "ok").Intent
		change := func(mode string) {
			actor := startNativePinActor(t, f, root, mode, fixtureCustodian)
			actor.call(t, writerFixtureRequest{Identity: boot.Identity}, "ok")
			actor.kill()
		}
		change("crlf")
		// The credential still unlocks the original bundle; only raw bytes changed.
		assertSelected(t, active)
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: proposal}, "custody")
		if got := writer.call(t, writerFixtureRequest{Action: "reconcile", Intent: proposal}, "ok").Selection; got != VaultOriginalSelected {
			t.Fatal("same-inode identity rewrite advanced current")
		}
		restart(t)
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: active}, "custody")
		writer.call(t, writerFixtureRequest{Action: "select", Enrollment: location}, "state")
		change("lf")
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: proposal}, "conflict")
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: active}, "ok")
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: proposal}, "ok")
		active = proposal
		assertSelected(t, active)
	}) {
		return
	}

	if !t.Run("legacy_current_remains_maintenance_only", func(t *testing.T) {
		writer.call(t, writerFixtureRequest{Action: "strip-test-stage-pin", Intent: active}, "ok")
		restart(t)
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: active}, "ok")
		assertSelected(t, active)
		writer.call(t, writerFixtureRequest{Action: "check-must-refuse", Intent: active}, "custody")
	}) {
		return
	}

	t.Run("ambiguous_commit_fences_scope_until_exact_recovery", func(t *testing.T) {
		busy := func() {
			t.Helper()
			contender := f.startWriterActor(t, root, "contender", fixtureOwner)
			contender.call(t, writerFixtureRequest{}, "busy")
			contender.kill()
		}
		proposal := writer.call(t, writerFixtureRequest{Action: "prepare-set", Enrollment: location, Original: active.Proposed}, "ok").Intent
		writer.call(t, writerFixtureRequest{Action: "activate", Intent: proposal, Fault: "final-admission"}, "indeterminate")
		if got := writer.call(t, writerFixtureRequest{Action: "reconcile", Intent: proposal}, "ok").Selection; got != VaultProposedSelected {
			t.Fatal("fault injection did not reach the visible proposal")
		}
		writer.call(t, writerFixtureRequest{Action: "check-must-refuse", Intent: proposal}, "state")
		busy()
		restart(t)
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: active}, "conflict")
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: proposal}, "ok")
		assertSelected(t, proposal)
		writer.call(t, writerFixtureRequest{Action: "observe-wire", Intent: proposal}, "ok")

		// Witness only the writer guard's refusal path, not an authenticated bridge or exec.
		writer.call(t, writerFixtureRequest{Action: "abandon-refused-inspection", Intent: proposal}, "unreachable-fenced")
		busy()
		restart(t)
		writer.call(t, writerFixtureRequest{Action: "recover", Enrollment: location, Intent: proposal}, "ok")
		assertSelected(t, proposal)
	})
}

func startNativePinActor(t *testing.T, f *linuxRealFixture, root *os.File, role string, uid int) *nativeWriterActor {
	t.Helper()
	args := linuxFixtureActorArgs(f.binary, uid, uid)
	args = append(args[:len(args)-2], "-test.run=^TestLinuxVaultWriterPinFixtureActor$", "-vault-linux-writer-pin-fixture-actor="+role)
	cmd := exec.CommandContext(t.Context(), args[0], args[1:]...)
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "LC_ALL=C"}
	cmd.ExtraFiles = []*os.File{root, f.proc}
	return startWriterFixtureActor(t, cmd, os.Stderr)
}

func TestLinuxVaultWriterPinFixtureActor(t *testing.T) {
	role := *writerPinFixtureRole
	if role == "" {
		t.Skip("internal unprivileged pin fixture actor")
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	uid := uint32(fixtureOwner)
	switch role {
	case "writer":
	case "lf", "crlf":
		uid = fixtureCustodian
	default:
		t.Fatal("unknown pin fixture role")
	}
	proc, err := openLinuxProcSelf(4)
	fixtureOK(t, err)
	defer closeLinuxFD(proc)
	groups, err := unix.Getgroups()
	fixtureOK(t, err)
	if len(groups) != 0 || !linuxDaemonCredentials(proc, LinuxCustody{DaemonUID: uid, DaemonGID: uid}) {
		t.Fatal("pin fixture actor lacks the exact UID/GID, empty groups, no-new-privs, or cleared capabilities")
	}
	_, _ = fmt.Fprintf(os.Stderr, "vault pin fixture actor %s: uid=%d gid=%d supplementary=0 capabilities=0 no_new_privs=1\n", role, unix.Geteuid(), unix.Getegid())
	root := os.NewFile(3, "pin fixture root")
	defer closeWriterHandle(root)
	replyFile := os.NewFile(writerFixtureReplyFD, "pin fixture response")
	defer closeWriterHandle(replyFile)
	dec, enc := json.NewDecoder(os.Stdin), json.NewEncoder(replyFile)
	var boot writerFixtureRequest
	fixtureOK(t, dec.Decode(&boot))
	if role != "writer" {
		rewritePinnedFixtureIdentity(t, root, boot.Identity, role == "crlf")
		fixtureOK(t, enc.Encode(writerFixtureReply{Result: "ok"}))
		return
	}
	open := func(name string) *os.File {
		t.Helper()
		fd, err := openLinuxConfined(int(root.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY)
		fixtureOK(t, err)
		file := os.NewFile(uintptr(fd), "pin fixture directory")
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	var uname unix.Utsname
	fixtureOK(t, unix.Uname(&uname))
	profile := LinuxVaultWriteProfile{Root: root, Staging: open(writerFixtureStage), KernelRelease: unix.ByteSliceToString(uname.Release[:]),
		ProvisionerUID: fixtureOwner, CustodianUID: fixtureCustodian, DaemonGID: fixtureReaderGID}
	control, bundles := open(writerFixtureControl), open("bundle")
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
	defer func() {
		if writer != nil {
			closeWriterHandle(writer)
		}
	}()
	recipient, err := age.ParseX25519Recipient(boot.Recipient) //nolint:staticcheck // Native X25519 is the fixture's compatibility profile.
	fixtureOK(t, err)
	unlock := LinuxVaultUnlock{Recipient: recipient, Identity: boot.Identity}
	fixtureOK(t, enc.Encode(writerFixtureReply{Result: "ok"}))
	for {
		var req writerFixtureRequest
		if err := dec.Decode(&req); errors.Is(err, io.EOF) {
			return
		} else {
			fixtureOK(t, err)
		}
		switch req.Action {
		case "observe-wire":
			observeNativePinWire(t, writer, req.Intent)
		case "strip-test-stage-pin":
			fixtureOK(t, writer.inLocation(req.Intent.Enrollment, func(dir vaultDir) error {
				record, err := writer.readWriterIntent(dir, req.Intent)
				if err != nil || record.Launch == nil {
					return ErrWriterState
				}
				record.Launch = nil
				return dir.saveRecord(intentName(req.Intent.Proposed.ID), record, true)
			}))
		case "check-must-refuse":
			err := writer.WithLaunchApproval(writerFixtureBinding, req.Intent.Enrollment, func(LinuxVaultLaunchApproval) error {
				t.Fatal("unqualified selection reached the writer guard continuation")
				return ErrWriterState
			})
			fixtureOK(t, enc.Encode(writerFixtureReply{Result: nativePinResult(t, err)}))
			continue
		case "abandon-refused-inspection":
			collected := refusePinFixtureInspection(t, writer, req.Intent)
			writer = nil
			runtime.GC()
			select {
			case <-collected:
			case <-time.After(2 * time.Second):
				t.Fatal("abandoned writer was not collected")
			}
			runtime.GC()
			fixtureOK(t, enc.Encode(writerFixtureReply{Result: "unreachable-fenced"}))
			// Keep this process alive for the separate contender; only process exit can release the raw FD.
			var stop writerFixtureRequest
			_ = dec.Decode(&stop)
			return
		default:
			reply, err := nativeWriterOperation(t, writer, unlock, req)
			reply.Result = nativePinResult(t, err)
			fixtureOK(t, enc.Encode(reply))
			continue
		}
		fixtureOK(t, enc.Encode(writerFixtureReply{Result: "ok"}))
	}
}

func nativePinResult(t *testing.T, err error) string {
	t.Helper()
	if errors.Is(err, ErrWriterCustody) {
		return "custody"
	}
	return writerFixtureResult(t, err)
}

func refusePinFixtureInspection(t *testing.T, w *LinuxVaultWriter, intent VaultIntent) <-chan struct{} {
	t.Helper()
	stage := fixtureFinishedPinStage(t, w, intent)
	invoked := false
	err := w.WithLaunchApproval(writerFixtureBinding, intent.Enrollment, func(got LinuxVaultLaunchApproval) error {
		invoked = true
		if got.Intent != intent || got.Binding.ScopeID != writerFixtureBinding.ScopeID ||
			!slices.Equal(got.Binding.Roles, writerFixtureBinding.Roles) || got.IdentityObject != stage.Identity ||
			got.IdentitySHA256 != stage.Launch.IdentitySHA256 {
			t.Error("writer presented a different pinned approval tuple to the continuation")
		}
		return errors.New("fixture deliberately declines approval; no launcher or child exists")
	})
	if !invoked || !errors.Is(err, ErrWriterIndeterminate) || !errors.Is(w.Close(), ErrWriterIndeterminate) {
		t.Fatal("writer did not fence its scope after a refused continuation")
	}
	collected := make(chan struct{})
	runtime.AddCleanup(w, func(ch chan struct{}) { close(ch) }, collected)
	return collected
}

func fixtureFinishedPinStage(t *testing.T, w *LinuxVaultWriter, intent VaultIntent) vaultStage {
	t.Helper()
	var stage vaultStage
	fixtureOK(t, w.inLocation(intent.Enrollment, func(dir vaultDir) error {
		var err error
		stage, err = w.readWriterIntent(dir, intent)
		if err != nil || stage.Launch == nil || stage.Canceled {
			return ErrWriterCustody
		}
		return nil
	}))
	return stage
}

func observeNativePinWire(t *testing.T, w *LinuxVaultWriter, intent VaultIntent) {
	t.Helper()
	maintenance, err := w.custody.authorize(intentIdentityRequest(w.binding.ScopeID, intent, VaultCustodyRead))
	fixtureOK(t, err)
	capture, err := captureWriterIdentity(maintenance)
	defer clear(capture)
	fixtureOK(t, err)
	object, err := writerIdentityID(maintenance)
	fixtureOK(t, err)
	fixtureOK(t, maintenance.Close())
	if len(capture) == 0 {
		t.Fatal("no readable identity on the authorized maintenance FD")
	}
	want := fmt.Sprintf("%x", sha256.Sum256(capture))
	stage := fixtureFinishedPinStage(t, w, intent)
	if stage.Identity != object || stage.Launch.IdentitySHA256 != want {
		t.Fatal("the staged proof does not bind the authorized maintenance capture")
	}

	req := intentIdentityRequest(w.binding.ScopeID, intent, VaultCustodyRevalidateLaunchPin)
	req.Challenge, err = newVaultID()
	fixtureOK(t, err)
	req.LaunchPin = &LinuxVaultIdentityPinRequest{Roles: w.binding.Roles, Object: object}
	request, err := json.Marshal(req)
	fixtureOK(t, err)
	expected, err := json.Marshal(linuxVaultIdentityPinReply{Request: request, IdentitySHA256: want})
	fixtureOK(t, err)
	conn := w.custody.conn
	n, ancillary, err := conn.WriteMsgUnix(request, nil, nil)
	fixtureOK(t, err)
	if n != len(request) || ancillary != 0 {
		t.Fatal("could not write the exact pin-only request")
	}
	var raw [maxVaultRecord]byte
	var control [256]byte
	n, ancillary, flags, _, err := conn.ReadMsgUnix(raw[:], control[:])
	fixtureOK(t, err)
	if ancillary > 0 {
		messages, _ := unix.ParseSocketControlMessage(control[:ancillary])
		for i := range messages {
			fds, _ := unix.ParseUnixRights(&messages[i])
			for _, fd := range fds {
				closeLinuxFD(fd)
			}
		}
	}
	if ancillary != 0 || flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 || !bytes.Equal(raw[:n], expected) {
		t.Fatal("pin-only packet carried additional data, ancillary rights, or a different proof")
	}
}

func rewritePinnedFixtureIdentity(t *testing.T, root *os.File, identity EntryID, toCRLF bool) {
	t.Helper()
	if !validID(identity) {
		t.Fatal("invalid fixture identity selector")
	}
	name := "identity/" + identityName(identity)
	fd, err := openLinuxConfined(int(root.Fd()), name, unix.O_RDWR|unix.O_NONBLOCK)
	fixtureOK(t, err)
	file := os.NewFile(uintptr(fd), "held fixture identity")
	defer closeWriterHandle(file)
	before, err := writerIdentityID(file)
	fixtureOK(t, err)
	raw, err := captureWriterIdentity(file)
	defer clear(raw)
	fixtureOK(t, err)
	from, to := []byte("\r\n"), []byte("\n")
	if toCRLF {
		from, to = to, from
	}
	line, found := bytes.CutSuffix(raw, from)
	if !found || len(line) == 0 || bytes.IndexAny(line, "\r\n") >= 0 {
		t.Fatal("fixture identity did not have the expected one-line ending")
	}
	fixtureOK(t, file.Truncate(int64(len(line)+len(to))))
	n, err := file.WriteAt(to, int64(len(line)))
	fixtureOK(t, err)
	if n != len(to) {
		t.Fatal("fixture identity rewrite was incomplete")
	}
	fixtureOK(t, file.Sync())
	reopened, err := openLinuxConfined(int(root.Fd()), name, unix.O_RDONLY|unix.O_NONBLOCK)
	fixtureOK(t, err)
	hold := os.NewFile(uintptr(reopened), "reopened fixture identity")
	defer closeWriterHandle(hold)
	after, err := writerIdentityID(hold)
	fixtureOK(t, err)
	if before != after {
		t.Fatal("fixture rewrite changed the generation-bearing object identity")
	}
	got, err := captureWriterIdentity(hold)
	defer clear(got)
	fixtureOK(t, err)
	body, found := bytes.CutSuffix(got, to)
	if !found || !bytes.Equal(body, line) {
		t.Fatal("reopened identity did not preserve the key line with exactly the requested ending")
	}
}
