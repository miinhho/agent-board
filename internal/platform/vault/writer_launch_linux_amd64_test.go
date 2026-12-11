package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestLinuxVaultWriterLaunchPinExactBytesAndGuard(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, intent := writerInitial(t, w, unlock)
	fd, capture, object := writerTestIdentity(t, custody, unlock)
	defer closeWriterHandle(fd)
	defer clear(capture)
	digest := sha256.Sum256(capture)
	expectedPin := hex.EncodeToString(digest[:])
	request := intentIdentityRequest(w.binding.ScopeID, intent, VaultCustodyStageLaunchPin)
	request.LaunchPin = &LinuxVaultIdentityPinRequest{Roles: w.binding.Roles, Object: object}
	_, sent, data, returned, err := w.custody.exchange(request)
	if returned >= 0 {
		_ = unix.Close(returned)
		t.Fatal("pin-only reply unexpectedly delegated a descriptor")
	}
	var response linuxVaultIdentityPinReply
	if err != nil || parseVaultRecord(data, &response) != nil || !bytes.Equal(sent, response.Request) || response.IdentitySHA256 != expectedPin {
		t.Fatal("custodian did not return the exact bounded identity pin")
	}
	maintenance, err := w.custody.authorize(intentIdentityRequest(w.binding.ScopeID, intent, VaultCustodyStage))
	if err != nil {
		t.Fatal(err)
	}
	received, err := captureWriterIdentity(maintenance)
	defer clear(received)
	closeWriterHandle(maintenance)
	if err != nil || !bytes.Equal(received, capture) {
		t.Fatal("maintenance reply did not carry a readable identity FD")
	}
	if err := w.Activate(intent, unlock); err != nil {
		t.Fatal(err)
	}

	ref := Ref{ID: writerEntryID, Type: DatabasePassword}
	update, err := w.PrepareSet(location, intent.Proposed, ref, []byte("not selected"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	control, err := writerStat(w.control.file)
	if err != nil {
		t.Fatal(err)
	}
	w.control.profile.beforeSync = func(file *os.File) error {
		st, err := writerStat(file)
		if err == nil && st.Ino == control.Ino && st.Mnt_id == control.Mnt_id {
			return unix.EIO
		}
		return err
	}
	if err := w.Activate(update, unlock); !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("reservation barrier: %v", err)
	}
	w.control.profile.beforeSync = nil
	w = restartWriterFixture(t, w)
	unexpected := func(LinuxVaultLaunchApproval) error {
		t.Error("an inadmissible session disclosed launch approval")
		return ErrWriterState
	}
	if err := w.WithLaunchApproval(w.binding, location, unexpected); !errors.Is(err, ErrWriterState) {
		t.Fatalf("unready owner: %v", err)
	}
	if err := w.RecoverAuthority(location, &intent, unlock); !errors.Is(err, ErrWriterConflict) {
		t.Fatalf("pending reservation admitted the settled stage: %v", err)
	}
	if err := w.CancelPublication(update, unlock); err != nil {
		t.Fatal(err)
	}
	if err := w.WithLaunchApproval(Binding{ScopeID: w.binding.ScopeID, Roles: []string{"other"}}, location, unexpected); !errors.Is(err, ErrWriterCustody) {
		t.Fatalf("wrong binding: %v", err)
	}

	// After recovery, CHECK needs the recorded approval, not live key access.
	w.custody = nil
	defer func() { _ = unix.Close(w.owner.lockFD) }() // Stand in for host process teardown.
	approval := make(chan LinuxVaultLaunchApproval, 1)
	end := make(chan struct{})
	defer close(end)
	done := make(chan error, 1)
	go func() {
		done <- w.WithLaunchApproval(w.binding, location, func(grant LinuxVaultLaunchApproval) error {
			approval <- grant
			<-end
			return errors.New("bridge lost before child exit was confirmed")
		})
	}()
	select {
	case grant := <-approval:
		if grant.Binding.ScopeID != w.binding.ScopeID || !slices.Equal(grant.Binding.Roles, w.binding.Roles) ||
			grant.Intent != intent || grant.IdentityObject != object || grant.IdentitySHA256 != expectedPin {
			t.Error("owner did not approve the exact settled stage")
		}
	case err := <-done:
		t.Fatalf("no approved stage after exact recovery: %v", err)
	case <-t.Context().Done():
		t.Fatal("launch guard did not receive settled selection")
	}
	if w.owner.mu.TryLock() {
		w.owner.mu.Unlock()
		t.Error("writer released the mutation guard while approval was in use")
	}
	// Let the bridge refuse without pretending it confirmed any child exit.
	end <- struct{}{}
	if err := <-done; !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("ambiguous bridge: %v", err)
	}
	if _, err := w.NewLocation(writerDeployment); !errors.Is(err, ErrWriterState) {
		t.Fatalf("writer resumed mutation after ambiguous bridge: %v", err)
	}
	if err := w.Close(); !errors.Is(err, ErrWriterIndeterminate) {
		t.Fatalf("ambiguous bridge released the scope through Close: %v", err)
	}
	if contender, err := w.control.acquireLock(); !errors.Is(err, ErrWriterBusy) {
		if contender != nil {
			closeWriterHandle(contender)
		}
		t.Fatalf("ambiguous bridge released the lifetime scope lock: %v", err)
	}
}

func TestLinuxVaultWriterStageRequiresCustodianCaptureToMatch(t *testing.T) {
	changeBeforePin := make(chan func() error, 1)
	w, custody, _ := writerFixtureWithPolicy(t, func(req LinuxVaultCustodyRequest) bool {
		if req.Purpose != VaultCustodyStageLaunchPin {
			return true
		}
		if req.LaunchPin == nil || !slices.Equal(req.LaunchPin.Roles, []string{"inbox"}) {
			t.Error("custodian did not receive the installed role set")
			return false
		}
		select {
		case change := <-changeBeforePin:
			if err := change(); err != nil {
				t.Errorf("rewriting identity before independent capture: %v", err)
				return false
			}
		default:
		}
		return true
	})
	unlock := writerKey(t, custody)
	fd, capture, _ := writerTestIdentity(t, custody, unlock)
	defer closeWriterHandle(fd)
	changed := append(bytes.Clone(bytes.TrimSuffix(capture, []byte("\n"))), '\r', '\n')
	defer clear(changed)
	changeBeforePin <- func() error {
		return os.WriteFile(filepath.Join(custody.file.Name(), identityName(unlock.Identity)), changed, 0640)
	}
	location, err := w.NewLocation(writerDeployment)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Enroll(location); err != nil {
		t.Fatal(err)
	}
	entries := map[EntryID]Entry{writerEntryID: {Type: DatabasePassword, Value: []byte("synthetic")}}
	if intent, err := w.PrepareInit(location, entries, unlock); !errors.Is(err, ErrWriterCustody) || intent != (VaultIntent{}) {
		t.Fatalf("stage accepted a digest of different raw identity bytes: %v", err)
	}
	if err := w.inLocation(location, func(dir vaultDir) error {
		children, err := dir.file.ReadDir(-1)
		for _, child := range children {
			if strings.HasPrefix(child.Name(), "bundle-") || strings.HasPrefix(child.Name(), "intent-") {
				t.Error("unapproved ciphertext or stage record was promoted")
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	intent, err := w.PrepareInit(location, entries, unlock)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(intent, unlock); err != nil {
		t.Fatalf("valid CRLF capture did not activate once both peers agreed: %v", err)
	}
}

func TestLinuxVaultWriterRejectsInvalidIdentityBeforePublishingStage(t *testing.T) {
	w, custody, _ := writerFixture(t)
	location, err := w.NewLocation(writerDeployment)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Enroll(location); err != nil {
		t.Fatal(err)
	}
	recipient := writerKey(t, custody).Recipient
	entries := map[EntryID]Entry{writerEntryID: {Type: DatabasePassword, Value: []byte("synthetic")}}
	for _, tc := range []struct {
		name, data string
		want       error
	}{
		{name: "malformed", data: "not a native age key", want: ErrCredential},
		{name: "oversized", data: strings.Repeat("X", maxIdentityBytes+1), want: ErrTooLarge},
		{name: "pin matches wrong identity", want: ErrUnlock},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := writerKey(t, custody)
			target.Recipient = recipient
			if tc.data != "" {
				if err := os.WriteFile(filepath.Join(custody.file.Name(), identityName(target.Identity)), []byte(tc.data), 0640); err != nil {
					t.Fatal(err)
				}
			}
			if stage, err := w.PrepareInit(location, entries, target); !errors.Is(err, tc.want) || stage != (VaultIntent{}) {
				t.Fatalf("invalid identity gave a publication intent or wrong refusal: %v", err)
			}
		})
	}
	if err := w.inLocation(location, func(dir vaultDir) error {
		children, err := dir.file.ReadDir(-1)
		for _, child := range children {
			if strings.HasPrefix(child.Name(), "bundle-") || strings.HasPrefix(child.Name(), "intent-") {
				t.Error("invalid identity left a promoted bundle or intent")
			}
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLinuxVaultWriterLaunchPinRejectsSameInodeRewrite(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, first := writerInitial(t, w, unlock)
	if err := w.Activate(first, unlock); err != nil {
		t.Fatal(err)
	}
	ref := Ref{ID: writerEntryID, Type: DatabasePassword}
	update, err := w.PrepareSet(location, first.Proposed, ref, []byte("new"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	fd, capture, before := writerTestIdentity(t, custody, unlock)
	defer closeWriterHandle(fd)
	defer clear(capture)
	path := filepath.Join(custody.file.Name(), identityName(unlock.Identity))
	changed := append(bytes.Clone(bytes.TrimSuffix(capture, []byte("\n"))), '\r', '\n')
	defer clear(changed)
	if err := os.WriteFile(path, changed, 0640); err != nil {
		t.Fatal(err)
	}
	other, otherCapture, after := writerTestIdentity(t, custody, unlock)
	closeWriterHandle(other)
	clear(otherCapture)
	if before != after {
		t.Fatal("identity rewrite changed the filesystem object")
	}
	// This is still valid key material for the same snapshot in ordinary reads.
	checkWriterValues(t, w, location, first.Proposed, unlock, "initial")
	if err := w.Activate(update, unlock); !errors.Is(err, ErrWriterCustody) {
		t.Fatalf("activate accepted changed identity content: %v", err)
	}
	checkWriterSelection(t, w, update, VaultOriginalSelected)
	w = restartWriterFixture(t, w)
	if err := w.RecoverAuthority(location, &first, unlock); !errors.Is(err, ErrWriterCustody) {
		t.Fatalf("epoch recovery accepted changed identity content: %v", err)
	}
	if _, err := w.ActiveRevision(location); !errors.Is(err, ErrWriterState) {
		t.Fatalf("epoch became ready without its content pin: %v", err)
	}
	if err := os.WriteFile(path, capture, 0640); err != nil {
		t.Fatal(err)
	}
	if err := w.RecoverAuthority(location, &first, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, w, location, first.Proposed, unlock, "initial")
}

func TestLinuxVaultWriterLaunchPinRefusesMalformedStoredObject(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, intent := writerInitial(t, w, unlock)
	if err := w.Activate(intent, unlock); err != nil {
		t.Fatal(err)
	}
	var stage vaultStage
	if err := w.inLocation(location, func(dir vaultDir) error {
		var err error
		stage, err = w.readWriterIntent(dir, intent)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []LinuxVaultIdentityObject{
		{Filesystem: stage.Identity.Filesystem, HandleType: stage.Identity.HandleType, Handle: "abcd"},
		{Filesystem: stage.Identity.Filesystem, HandleType: stage.Identity.HandleType + 1, Handle: stage.Identity.Handle},
	} {
		stage.Identity = invalid
		if err := w.inLocation(location, func(dir vaultDir) error {
			return dir.saveRecord(intentName(intent.Proposed.ID), stage, true)
		}); err != nil {
			t.Fatal(err)
		}
		if err := w.WithLaunchApproval(w.binding, location, func(LinuxVaultLaunchApproval) error {
			t.Error("malformed stored object reached the bridge")
			return ErrWriterState
		}); !errors.Is(err, ErrWriterCustody) {
			t.Fatalf("malformed stored identity: %v", err)
		}
	}
}

func TestLinuxVaultWriterUnpinnedStageRemainsMaintenanceOnly(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, intent := writerInitial(t, w, unlock)
	if err := w.inLocation(location, func(dir vaultDir) error {
		stage, err := w.readWriterIntent(dir, intent)
		if err != nil {
			return err
		}
		stage.Launch = nil
		return dir.saveRecord(intentName(intent.Proposed.ID), stage, true)
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(intent, unlock); err != nil {
		t.Fatal(err)
	}
	w = restartWriterFixture(t, w)
	if err := w.RecoverAuthority(location, &intent, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, w, location, intent.Proposed, unlock, "initial")
	if err := w.WithLaunchApproval(w.binding, location, func(LinuxVaultLaunchApproval) error {
		t.Error("legacy stage produced a launch grant by re-reading its key")
		return ErrWriterState
	}); !errors.Is(err, ErrWriterCustody) {
		t.Fatalf("legacy stage: %v", err)
	}
}

func writerTestIdentity(t *testing.T, custody vaultDir, unlock LinuxVaultUnlock) (*os.File, []byte, LinuxVaultIdentityObject) {
	t.Helper()
	key, err := custody.open(identityName(unlock.Identity))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = key.Close() })
	capture, err := captureWriterIdentity(key)
	t.Cleanup(func() { clear(capture) })
	if err != nil {
		t.Fatal(err)
	}
	object, err := writerIdentityID(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, capture, object
}

func TestLinuxVaultCustodyPinRejectsSubstitutedReplies(t *testing.T) {
	id, err := newVaultID()
	if err != nil {
		t.Fatal(err)
	}
	addr := &net.UnixAddr{Name: "@agent-board-vault-pin-test-" + string(id), Net: "unixpacket"}
	listener, err := net.ListenUnix("unixpacket", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(listener)
	for _, scenario := range []string{"challenge", "role", "intent", "object", "purpose", "digest", "descriptor", "truncation"} {
		t.Run(scenario, func(t *testing.T) {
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
			deadline := time.Now().Add(2 * time.Second)
			if err := errors.Join(client.SetDeadline(deadline), server.SetDeadline(deadline)); err != nil {
				t.Fatal(err)
			}
			knownDigest := digestVaultBytes([]byte("synthetic identity digest input"))
			request := LinuxVaultCustodyRequest{
				Scope: "pin-scope", Purpose: VaultCustodyStageLaunchPin,
				Intent: VaultIntent{Enrollment: VaultEnrollment{Location: writerEntryID, Deployment: writerDeployment},
					Proposed: VaultRevision{ID: writerOtherID, Generation: 1, Mode: identityMode, Identity: writerEntryID, CiphertextSHA256: knownDigest}},
				LaunchPin: &LinuxVaultIdentityPinRequest{Roles: []string{"inbox"}, Object: LinuxVaultIdentityObject{HandleType: 1, Handle: "0102000001020000"}},
			}
			serverDone := make(chan error, 1)
			go func() { serverDone <- substitutedPinReply(server, knownDigest, scenario) }()
			_, approvalErr := (&LinuxVaultCustodyChannel{conn: client}).approveLaunchPin(request, knownDigest)
			if err := <-serverDone; err != nil {
				t.Fatal(err)
			}
			if !errors.Is(approvalErr, ErrWriterCustody) {
				t.Fatalf("substituted pin reply was not refused: %v", approvalErr)
			}
		})
	}
}

func substitutedPinReply(conn *net.UnixConn, digest, scenario string) error {
	packet, fd, err := receiveCustody(conn)
	if fd >= 0 {
		_ = unix.Close(fd)
		return ErrWriterCustody
	}
	var req LinuxVaultCustodyRequest
	if err != nil || parseVaultRecord(packet, &req) != nil || !req.valid() {
		return ErrWriterCustody
	}
	var rights []byte
	switch scenario {
	case "challenge":
		prior, err := newVaultID()
		if err != nil {
			return err
		}
		req.Challenge = prior
	case "role":
		req.LaunchPin.Roles[0] = "gateway"
	case "intent":
		req.Intent.Proposed.Generation++
	case "object":
		req.LaunchPin.Object.Handle = "0102000001030000"
	case "purpose":
		req.Purpose = VaultCustodyRevalidateLaunchPin
	case "digest":
		digest = digestVaultBytes([]byte("different raw bytes"))
	case "descriptor":
		file, err := os.Open(os.DevNull)
		if err != nil {
			return err
		}
		defer closeWriterHandle(file)
		rights = unix.UnixRights(int(file.Fd()))
	case "truncation":
		_, _, err := conn.WriteMsgUnix(make([]byte, maxVaultRecord+1), nil, nil)
		return err
	}
	request, err := json.Marshal(req)
	if err != nil {
		return err
	}
	response, err := json.Marshal(linuxVaultIdentityPinReply{Request: request, IdentitySHA256: digest})
	if err != nil {
		return err
	}
	_, _, err = conn.WriteMsgUnix(response, rights, nil)
	return err
}
