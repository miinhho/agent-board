package vault

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const writerEntryID EntryID = "11111111111111111111111111111111"
const writerOtherID EntryID = "22222222222222222222222222222222"
const writerDeployment EntryID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// The real syscalls run on this unprivileged fixture's filesystem. The fixture
// does not assert that its mount, same-UID accounts or failure hook are qualified.
func writerFixture(t *testing.T) (w *LinuxVaultWriter, identities vaultDir, allow *atomic.Bool) {
	t.Helper()
	return writerFixtureWithPolicy(t, func(LinuxVaultCustodyRequest) bool { return true })
}

func writerFixtureWithPolicy(t *testing.T, authorized func(LinuxVaultCustodyRequest) bool) (w *LinuxVaultWriter, identities vaultDir, allow *atomic.Bool) {
	t.Helper()
	dir := func(name string) *os.File {
		t.Helper()
		path := filepath.Join(t.TempDir(), name)
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		file, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	control, locations, custody := dir("control"), dir("locations"), dir("identities")
	st, err := writerStat(control)
	if err != nil {
		t.Fatal(err)
	}
	var filesystem unix.Statfs_t
	if err := unix.Fstatfs(int(control.Fd()), &filesystem); err != nil {
		t.Fatal(err)
	}
	if filesystem.Type != unix.EXT4_SUPER_MAGIC {
		t.Skip("requires TMPDIR on ext4 for real immutable identity handles")
	}
	fs := &vaultWriterFS{mountID: st.Mnt_id, major: st.Dev_major, minor: st.Dev_minor}
	fs.staging = dir("group-staging")
	if err := fs.staging.Chmod(os.ModeSetgid | 0700); err != nil {
		t.Fatal(err)
	}
	makeDir := func(file *os.File) vaultDir {
		t.Helper()
		value, err := fs.directory(file, st.Uid, st.Gid)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	book, cells, identities := makeDir(control), makeDir(locations), makeDir(custody)
	// The custodian has its own profile in production. Only the writer's
	// profile should see the fault hooks installed by the test.
	custodyProfile := *fs
	identities.profile = &custodyProfile
	binding := Binding{ScopeID: "writer-test", Roles: []string{"inbox"}}
	if err := book.installLock(); err != nil {
		t.Fatal(err)
	}
	if err := book.saveRecord(admissionName, vaultAdmission{Version: 1, Scope: binding.ScopeID, Roles: binding.Roles, Phase: unassigned}, false); err != nil {
		t.Fatal(err)
	}
	socketID, err := newVaultID()
	if err != nil {
		t.Fatal(err)
	}
	address := &net.UnixAddr{Name: "@agent-board-vault-test-" + string(socketID), Net: "unixpacket"}
	listener, err := net.ListenUnix("unixpacket", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	client, err := net.DialUnix("unixpacket", nil, address)
	if err != nil {
		t.Fatal(err)
	}
	server, err := listener.AcceptUnix()
	if err != nil {
		_ = client.Close()
		t.Fatal(err)
	}
	if !writerPeer(client, st.Uid) || writerPeer(client, st.Uid+1) {
		t.Fatal("unexpected kernel peer credential")
	}
	done := make(chan error, 1)
	allow = new(atomic.Bool)
	allow.Store(true)
	go func() {
		defer closeWriterHandle(server)
		done <- serveLinuxVaultCustody(identities, server, func(req LinuxVaultCustodyRequest) bool {
			return req.Scope == binding.ScopeID && allow.Load() && authorized(req)
		})
	}()
	t.Cleanup(func() {
		_ = client.Close()
		select {
		case err := <-done:
			if err != nil && (allow.Load() || !errors.Is(err, ErrWriterCustody)) {
				t.Errorf("custodian: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("custodian did not close")
		}
	})
	channel := &LinuxVaultCustodyChannel{conn: client, peer: st.Uid, gid: st.Gid, profile: fs}
	w = &LinuxVaultWriter{control: book, locations: cells, binding: binding, custody: channel, validate: func(s *Snapshot) error {
		value, err := s.Resolve(Ref{ID: writerEntryID, Type: DatabasePassword})
		defer clear(value)
		if err != nil || bytes.Equal(value, []byte("reject")) {
			return ErrInvalidSnapshot
		}
		return nil
	}}
	if err := w.holdOwner(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	if err := w.RecoverAuthority(VaultEnrollment{}, nil, VaultUnlock{}); err != nil {
		t.Fatal(err)
	}
	return w, identities, allow
}

func TestLinuxVaultCustodyPeerDisconnectAndReconnect(t *testing.T) {
	id, err := newVaultID()
	if err != nil {
		t.Fatal(err)
	}
	addr := &net.UnixAddr{Name: "@agent-board-vault-test-" + string(id), Net: "unixpacket"}
	listener, err := net.ListenUnix("unixpacket", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(listener)
	if err := listener.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		disconnect bool
		want       error
	}{
		{name: "departed_writer", disconnect: true},
		{name: "replacement_read_error", want: ErrWriterCustody},
	} {
		if !t.Run(tc.name, func(t *testing.T) {
			client, err := net.DialUnix("unixpacket", nil, addr)
			if err != nil {
				t.Fatal(err)
			}
			defer closeWriterHandle(client)
			server, err := listener.AcceptUnix()
			if err != nil {
				t.Fatal(err)
			}
			defer closeWriterHandle(server)
			deadline := time.Now()
			if tc.disconnect {
				if err := client.Close(); err != nil {
					t.Fatal(err)
				}
				deadline = deadline.Add(time.Second)
			}
			if err := server.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			if err := serveLinuxVaultCustody(vaultDir{}, server, nil); !errors.Is(err, tc.want) {
				t.Fatalf("custody connection: got %v, want %v", err, tc.want)
			}
		}) {
			return
		}
	}
}

func writerKey(t *testing.T, custody vaultDir) VaultUnlock {
	t.Helper()
	id, recipient, err := makeLinuxVaultIdentity(custody)
	if err != nil {
		t.Fatal(err)
	}
	return VaultUnlock{Identity: id, Recipient: recipient}
}

func writerInitial(t *testing.T, w *LinuxVaultWriter, unlock VaultUnlock) (VaultEnrollment, VaultIntent) {
	t.Helper()
	location, err := w.NewLocation(writerDeployment)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Enroll(location); err != nil {
		t.Fatal(err)
	}
	intent, err := w.PrepareInit(location, map[EntryID]Entry{
		writerEntryID: {Type: DatabasePassword, Value: []byte("initial")},
		writerOtherID: {Type: WorkloadBearer, Value: []byte("must-survive")},
	}, unlock)
	if err != nil {
		t.Fatal(err)
	}
	return location, intent
}

func checkWriterSelection(t *testing.T, w *LinuxVaultWriter, intent VaultIntent, expected VaultSelection) {
	t.Helper()
	if actual, err := w.Reconcile(intent); err != nil || actual != expected {
		t.Fatalf("selection %q, wanted %q (error %v)", actual, expected, err)
	}
}

func checkWriterValues(t *testing.T, w *LinuxVaultWriter, location VaultEnrollment, revision VaultRevision, unlock VaultUnlock, expected string) {
	t.Helper()
	err := w.inLocation(location, func(dir vaultDir) error {
		snapshot, err := w.openRevision(dir, location, revision, unlock)
		if err != nil {
			return err
		}
		defer eraseSnapshot(snapshot)
		first, err := snapshot.Resolve(Ref{ID: writerEntryID, Type: DatabasePassword})
		if err != nil {
			return err
		}
		other, err := snapshot.Resolve(Ref{ID: writerOtherID, Type: WorkloadBearer})
		if err != nil || string(first) != expected || string(other) != "must-survive" {
			return ErrInvalidSnapshot
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLinuxVaultWriterCASAndLostAck(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, init := writerInitial(t, w, unlock)
	checkWriterSelection(t, w, init, VaultSelectionMissing)
	if _, err := w.ActiveRevision(location); !errors.Is(err, ErrWriterState) {
		t.Fatalf("unacknowledged stage selected: %v", err)
	}
	if err := w.Activate(init, unlock); err != nil {
		t.Fatal(err)
	}
	ref := Ref{ID: writerEntryID, Type: DatabasePassword}
	if _, err := w.PrepareSet(location, init.Proposed, ref, []byte("reject"), unlock); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("invalid target: %v", err)
	}
	first, err := w.PrepareSet(location, init.Proposed, ref, []byte("first"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	stale, err := w.PrepareSet(location, init.Proposed, ref, []byte("stale"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(first, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterSelection(t, w, first, VaultProposedSelected)
	if err := w.Activate(stale, unlock); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("stale activation: %v", err)
	}
	latest, err := w.PrepareSet(location, first.Proposed, ref, []byte("latest"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	forged := stale
	forged.Original = first.Proposed
	forged.Proposed.Generation++
	if err := w.Activate(forged, unlock); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("rewritten intent: %v", err)
	}
	if err := w.Activate(latest, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterSelection(t, w, first, VaultOtherSelected)
	checkWriterValues(t, w, location, latest.Proposed, unlock, "latest")
	checkWriterValues(t, w, location, init.Proposed, unlock, "initial")
}

func TestLinuxVaultWriterCustodyFailureDoesNotSelect(t *testing.T) {
	w, custody, allow := writerFixture(t)
	unlock := writerKey(t, custody)
	_, intent := writerInitial(t, w, unlock)
	allow.Store(false)
	if err := w.Activate(intent, unlock); !errors.Is(err, ErrWriterCustody) {
		t.Fatalf("activation without fresh custody: %v", err)
	}
	checkWriterSelection(t, w, intent, VaultSelectionMissing)
}

func TestLinuxVaultWriterIndeterminateIsNotDurable(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, init := writerInitial(t, w, unlock)
	if err := w.Activate(init, unlock); err != nil {
		t.Fatal(err)
	}
	update, err := w.PrepareSet(location, init.Proposed, Ref{ID: writerEntryID, Type: DatabasePassword}, []byte("new"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	locationFD, err := w.locations.child(string(location.Location))
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(locationFD.file)
	locStat, err := writerStat(locationFD.file)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	w.control.profile.beforeSync = func(file *os.File) error {
		st, err := writerStat(file)
		if err != nil {
			return err
		}
		if st.Ino == locStat.Ino {
			count++
			if count == 2 {
				return unix.EIO
			}
		}
		return nil
	}
	if err := w.Activate(update, unlock); !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("post-publication sync failure: %v", err)
	}
	checkWriterSelection(t, w, update, VaultProposedSelected)
	if _, err := w.PrepareSet(location, update.Proposed, Ref{ID: writerEntryID, Type: DatabasePassword}, []byte("no"), unlock); !errors.Is(err, ErrWriterState) {
		t.Fatalf("write admitted after durability failure: %v", err)
	}
	restarted := restartWriterFixture(t, w)
	if _, err := restarted.PrepareSet(location, update.Proposed, Ref{ID: writerEntryID, Type: DatabasePassword}, []byte("unrelated"), unlock); !errors.Is(err, ErrWriterState) {
		t.Fatalf("durable reservation not enforced by second opener: %v", err)
	}
	if _, err := restarted.ActiveRevision(location); !errors.Is(err, ErrWriterState) {
		t.Fatalf("startup selected pending revision: %v", err)
	}
	if err := restarted.ResumePublication(update, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, restarted, location, update.Proposed, unlock, "new")
}

func TestLinuxVaultWriterRekeyBackupAndRecoveryFence(t *testing.T) {
	w, custody, _ := writerFixture(t)
	old, replacement := writerKey(t, custody), writerKey(t, custody)
	location, init := writerInitial(t, w, old)
	if err := w.Activate(init, old); err != nil {
		t.Fatal(err)
	}
	rekey, err := w.PrepareRekey(location, init.Proposed, old, replacement)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(rekey, replacement); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ReadMetadata(location, rekey.Proposed, old); !errors.Is(err, ErrCredential) {
		t.Fatalf("old identity opened new revision: %v", err)
	}
	if err := w.Backup(location, init.Proposed, old, w.control.file, writerOtherID); err != nil {
		t.Fatal(err)
	}
	file, err := w.control.open("backup-" + string(writerOtherID) + ".age")
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, err := readWriterFile(file, maxCiphertextBytes)
	_ = file.Close()
	if err != nil || strings.Contains(string(ciphertext), "must-survive") {
		t.Fatalf("backup ciphertext: %v", err)
	}
	backup := VaultBackup{Enrollment: location, Revision: init.Proposed, Ciphertext: ciphertext, Unlock: old}
	wrong := backup
	wrong.Revision.CiphertextSHA256 = strings.Repeat("0", 64)
	if err := w.VerifyBackup(wrong); !errors.Is(err, ErrWriterState) {
		t.Fatalf("accepted a corrupted backup before fencing: %v", err)
	}
	wrongKey := backup
	wrongKey.Unlock = replacement
	if err := w.VerifyBackup(wrongKey); !errors.Is(err, ErrCredential) {
		t.Fatalf("accepted an unrelated unlock before fencing: %v", err)
	}
	if err := w.VerifyBackup(backup); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, w, location, rekey.Proposed, replacement, "initial")
	fresh, err := w.NewLocation(writerDeployment)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.BeginRecovery(location, fresh); err != nil {
		t.Fatal(err)
	}
	if _, err := w.PrepareSet(location, rekey.Proposed, Ref{ID: writerEntryID, Type: DatabasePassword}, []byte("stale"), replacement); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("old location remained writable: %v", err)
	}
	if _, err := w.PrepareRestore(fresh, VaultRevision{}, wrong, replacement); !errors.Is(err, ErrWriterState) {
		t.Fatalf("bad backup: %v", err)
	}
	if _, err := w.ActiveRevision(fresh); !errors.Is(err, ErrWriterState) {
		t.Fatalf("failed restore selected: %v", err)
	}
	restore, err := w.PrepareRestore(fresh, VaultRevision{}, backup, replacement)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(restore, replacement); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, w, fresh, restore.Proposed, replacement, "initial")
	if err := w.BeginRecovery(fresh, location); err == nil {
		t.Fatal("retired location was reenrolled")
	}
}

func restartWriterFixture(t *testing.T, w *LinuxVaultWriter) *LinuxVaultWriter {
	t.Helper()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	next := *w
	old := w.control.profile
	fs := &vaultWriterFS{mountID: old.mountID, major: old.major, minor: old.minor, staging: old.staging}
	next.control.profile, next.locations.profile = fs, fs
	if err := next.holdOwner(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = next.Close() })
	return &next
}

func TestLinuxVaultWriterStagingBarrierAndCancellation(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, init := writerInitial(t, w, unlock)
	if err := w.Activate(init, unlock); err != nil {
		t.Fatal(err)
	}
	cell, err := w.locations.child(string(location.Location))
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(cell.file)
	locationStat, err := writerStat(cell.file)
	if err != nil {
		t.Fatal(err)
	}
	ref := Ref{ID: writerEntryID, Type: DatabasePassword}
	w.control.profile.beforeSync = func(file *os.File) error {
		st, err := writerStat(file)
		if err == nil && st.Ino == locationStat.Ino {
			return unix.EIO
		}
		return err
	}
	if _, err := w.PrepareSet(location, init.Proposed, ref, []byte("never staged"), unlock); !errors.Is(err, ErrWriterStorage) {
		t.Fatalf("failed stage barrier was acknowledged: %v", err)
	}
	checkWriterSelection(t, w, init, VaultProposedSelected)
	w = restartWriterFixture(t, w)
	if err := w.RecoverAuthority(location, &init, unlock); err != nil {
		t.Fatal(err)
	}
	candidate, err := w.PrepareSet(location, init.Proposed, ref, []byte("abandoned"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	controlStat, err := writerStat(w.control.file)
	if err != nil {
		t.Fatal(err)
	}
	w.control.profile.beforeSync = func(file *os.File) error {
		st, err := writerStat(file)
		if err == nil && st.Ino == controlStat.Ino {
			return unix.EIO
		}
		return err
	}
	if err := w.Activate(candidate, unlock); !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("publication passed an unconfirmed reservation: %v", err)
	}
	checkWriterSelection(t, w, candidate, VaultOriginalSelected)
	w = restartWriterFixture(t, w)
	if err := w.CancelPublication(candidate, unlock); err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(candidate, unlock); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("canceled receipt became publishable: %v", err)
	}
	fresh, err := w.PrepareSet(location, init.Proposed, ref, []byte("replacement"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(fresh, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterSelection(t, w, candidate, VaultOtherSelected)
	checkWriterValues(t, w, location, fresh.Proposed, unlock, "replacement")
}

func TestLinuxVaultWriterLockReleasedByProcessExit(t *testing.T) {
	const marker = "unreachable fenced owner still running"
	if len(os.Args) >= 2 && os.Args[len(os.Args)-2] == "--" {
		dir, err := os.Open(os.Args[len(os.Args)-1])
		if err != nil {
			os.Exit(2)
		}
		st, err := writerStat(dir)
		if err != nil {
			os.Exit(2)
		}
		profile := &vaultWriterFS{mountID: st.Mnt_id, major: st.Dev_major, minor: st.Dev_minor}
		child := &LinuxVaultWriter{control: vaultDir{file: dir, profile: profile, owner: st.Uid, gid: st.Gid}}
		if child.holdOwner() != nil {
			os.Exit(2)
		}
		child.owner.launchFenced = true
		if !errors.Is(child.Close(), ErrWriterIndeterminate) {
			os.Exit(2)
		}
		collected := make(chan struct{})
		runtime.AddCleanup(child, func(ch chan struct{}) { close(ch) }, collected)
		child = nil
		runtime.GC()
		select {
		case <-collected:
		case <-time.After(2 * time.Second):
			os.Exit(2)
		}
		runtime.GC()
		_, _ = os.Stdout.WriteString(marker + "\n")
		// The parent terminates this process without a cooperative unlock.
		_, _ = os.Stdin.Read(make([]byte, 1))
		os.Exit(0)
	}
	w, _, _ := writerFixture(t)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run", "^TestLinuxVaultWriterLockReleasedByProcessExit$", "--", w.control.file.Name())
	out, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	in, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(in)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	remaining := true
	defer func() {
		if remaining {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	if line, err := bufio.NewReader(out).ReadString('\n'); err != nil || strings.TrimSpace(line) != marker {
		t.Fatalf("child lock: %q, %v", line, err)
	}
	if err := w.holdOwner(); !errors.Is(err, ErrWriterBusy) {
		t.Fatalf("another process bypassed the unreachable fenced owner's lock: %v", err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	remaining = false
	if err := w.holdOwner(); err != nil {
		t.Fatalf("lock remained held after owner death: %v", err)
	}
	if err := w.RecoverAuthority(VaultEnrollment{}, nil, VaultUnlock{}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.NewLocation(writerDeployment); err != nil {
		t.Fatalf("lock remained held after owner death: %v", err)
	}
}

func TestLinuxVaultWriterExplicitPassphrase(t *testing.T) {
	w, custody, _ := writerFixture(t)
	passphrase := VaultUnlock{Passphrase: []byte("confined synthetic test phrase")}
	location, init := writerInitial(t, w, passphrase)
	if err := w.Activate(init, writerKey(t, custody)); !errors.Is(err, ErrCredential) {
		t.Fatalf("wrong selected mode: %v", err)
	}
	checkWriterSelection(t, w, init, VaultSelectionMissing)
	if err := w.Activate(init, passphrase); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, w, location, init.Proposed, passphrase, "initial")
}

func TestLinuxVaultWriterMissingEstablishedRecordIsNotInit(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, init := writerInitial(t, w, unlock)
	if err := w.Activate(init, unlock); err != nil {
		t.Fatal(err)
	}
	dir, err := w.locations.child(string(location.Location))
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(dir.file)
	if err := unix.Unlinkat(dir.fd(), currentName, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := w.PrepareInit(location, nil, unlock); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("established location accepted init again: %v", err)
	}
	if err := w.Activate(init, unlock); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("stale init receipt repopulated missing selection: %v", err)
	}
	if _, err := w.Reconcile(init); !errors.Is(err, ErrWriterState) {
		t.Fatalf("missing established record reported as pristine: %v", err)
	}
}

func TestLinuxVaultWriterFinalAdmissionFailureFencesEpoch(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, init := writerInitial(t, w, unlock)
	if err := w.Activate(init, unlock); err != nil {
		t.Fatal(err)
	}
	ref := Ref{ID: writerEntryID, Type: DatabasePassword}
	update, err := w.PrepareSet(location, init.Proposed, ref, []byte("visible, not acknowledged"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	st, err := writerStat(w.control.file)
	if err != nil {
		t.Fatal(err)
	}
	controlSyncs := 0
	w.control.profile.beforeSync = func(file *os.File) error {
		stat, err := writerStat(file)
		if err == nil && stat.Ino == st.Ino {
			controlSyncs++
			if controlSyncs == 2 {
				return unix.EIO
			}
		}
		return err
	}
	if err := w.Activate(update, unlock); !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("failed final directory barrier was acknowledged: %v", err)
	}
	checkWriterSelection(t, w, update, VaultProposedSelected)
	otherClient := *w
	if _, err := otherClient.ActiveRevision(location); !errors.Is(err, ErrWriterState) {
		t.Fatalf("other client selected from poisoned owner: %v", err)
	}
	if err := otherClient.holdOwner(); !errors.Is(err, ErrWriterBusy) {
		t.Fatalf("competing supervisor entered the epoch: %v", err)
	}
	restarted := restartWriterFixture(t, w)
	if _, err := restarted.ActiveRevision(location); !errors.Is(err, ErrWriterState) {
		t.Fatalf("replacement inferred authority from visible recent: %v", err)
	}
	if _, err := restarted.PrepareSet(location, update.Proposed, ref, []byte("unrelated"), unlock); !errors.Is(err, ErrWriterState) {
		t.Fatalf("unrelated mutation advanced unrecovered epoch: %v", err)
	}
	if err := restarted.RecoverAuthority(location, &init, unlock); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("stale expected intent recovered authority: %v", err)
	}
	if err := restarted.RecoverAuthority(location, &update, unlock); err != nil {
		t.Fatal(err)
	}
	if got, err := restarted.ActiveRevision(location); err != nil || got != update.Proposed {
		t.Fatalf("exact recovery did not authorize startup: %v", err)
	}
}

func TestLinuxVaultWriterDifferentRolesCannotFenceEnrollment(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, init := writerInitial(t, w, unlock)
	if err := w.Activate(init, unlock); err != nil {
		t.Fatal(err)
	}
	replacement, err := w.NewLocation(writerDeployment)
	if err != nil {
		t.Fatal(err)
	}
	w = restartWriterFixture(t, w)
	other := *w
	other.binding.Roles = []string{"workspace"}
	if err := other.BeginRecovery(location, replacement); !errors.Is(err, ErrWriterState) {
		t.Fatalf("different roles gained recovery authority: %v", err)
	}
	if err := w.RecoverAuthority(location, &init, unlock); err != nil {
		t.Fatal(err)
	}
	if actual, err := w.ActiveRevision(location); err != nil || actual != init.Proposed {
		t.Fatalf("valid enrollment was fenced: %v", err)
	}
}

func TestLinuxVaultWriterRejectsSameKeyOnDifferentInode(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	_, intent := writerInitial(t, w, unlock)
	name := identityName(unlock.Identity)
	old, err := custody.open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(old)
	raw, err := readWriterFile(old, maxIdentityBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(raw)
	if err := unix.Renameat2(custody.fd(), name, custody.fd(), "old-identity", unix.RENAME_NOREPLACE); err != nil {
		t.Fatal(err)
	}
	if err := custody.publish(name, false, func(file *os.File) error {
		_, err := file.Write(raw)
		return err
	}, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(intent, unlock); !errors.Is(err, ErrWriterCustody) {
		t.Fatalf("accepted newly authorized but different identity inode: %v", err)
	}
	checkWriterSelection(t, w, intent, VaultSelectionMissing)
}

func TestLinuxVaultWriterRequiresDurableReservationOnResume(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, init := writerInitial(t, w, unlock)
	if err := w.Activate(init, unlock); err != nil {
		t.Fatal(err)
	}
	unused, err := w.NewLocation(writerDeployment)
	if err != nil {
		t.Fatal(err)
	}
	update, err := w.PrepareSet(location, init.Proposed, Ref{ID: writerEntryID, Type: DatabasePassword}, []byte("exact resumed"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	control, err := writerStat(w.control.file)
	if err != nil {
		t.Fatal(err)
	}
	failControl := func(file *os.File) error {
		st, err := writerStat(file)
		if err == nil && st.Ino == control.Ino && st.Mnt_id == control.Mnt_id {
			return unix.EIO
		}
		return err
	}
	w.control.profile.beforeSync = failControl
	if err := w.Activate(update, unlock); !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("failed initial reservation: %v", err)
	}
	checkWriterSelection(t, w, update, VaultOriginalSelected)

	w = restartWriterFixture(t, w)
	if err := w.BeginRecovery(location, unused); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("relocation discarded an unresolved intent: %v", err)
	}
	checkWriterSelection(t, w, update, VaultOriginalSelected)
	w.control.profile.beforeSync = failControl
	if err := w.ResumePublication(update, unlock); !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("second reservation failure was acknowledged: %v", err)
	}
	checkWriterSelection(t, w, update, VaultOriginalSelected)

	w = restartWriterFixture(t, w)
	if err := w.ResumePublication(update, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, w, location, update.Proposed, unlock, "exact resumed")
}
