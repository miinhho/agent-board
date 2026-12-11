package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"slices"
)

const vaultStageLaunchPinVersion = 1

type vaultStageLaunchPin struct {
	Version        int      `json:"version"`
	Scope          string   `json:"scope"`
	Roles          []string `json:"roles"`
	Challenge      EntryID  `json:"challenge"`
	IdentitySHA256 string   `json:"identity_sha256"`
}

func (s vaultStage) valid(binding Binding) bool {
	identity := s.Intent.Proposed.Mode == identityMode
	if !validIntent(s.Intent) || identity != s.Identity.valid() || (!identity && s.Identity != (LinuxVaultIdentityObject{})) {
		return false
	}
	p := s.Launch
	return p == nil || (identity && p.Version == vaultStageLaunchPinVersion && p.Scope == binding.ScopeID &&
		slices.Equal(p.Roles, binding.Roles) && validID(p.Challenge) && validVaultDigest(p.IdentitySHA256))
}

func validPinRoles(roles []string) bool {
	if len(roles) == 0 || len(roles) > maxRoles {
		return false
	}
	for i, role := range roles {
		if !validName(role, 64) || (i > 0 && role <= roles[i-1]) {
			return false
		}
	}
	return true
}

func validVaultDigest(digest string) bool {
	return len(digest) == 64 && isLowerHex(digest)
}

func captureWriterIdentity(key *os.File) ([]byte, error) {
	return io.ReadAll(&boundedReader{src: key, remaining: maxIdentityBytes})
}

func (w *LinuxVaultWriter) readStageSnapshot(ciphertext []byte, target LinuxVaultUnlock, stage *vaultStage, preparing bool) (*Snapshot, error) {
	purpose, pinPurpose := VaultCustodyActivate, VaultCustodyRevalidateLaunchPin
	if preparing {
		purpose, pinPurpose = VaultCustodyStage, VaultCustodyStageLaunchPin
	}
	intent := stage.Intent
	request := intentIdentityRequest(w.binding.ScopeID, intent, purpose)
	key, err := w.openUnlock(intent.Proposed, target, request)
	if err != nil {
		return nil, err
	}
	if key == nil {
		return readWriterSnapshot(ciphertext, intent.Proposed, target, nil, w.binding)
	}
	defer closeWriterHandle(key)
	object, err := writerIdentityID(key)
	if err != nil || (!preparing && object != stage.Identity) {
		return nil, ErrWriterCustody
	}
	if !preparing && stage.Launch == nil {
		return readWriterSnapshot(ciphertext, intent.Proposed, target, key, w.binding)
	}

	capture, err := captureWriterIdentity(key)
	defer clear(capture)
	if err != nil {
		return nil, err
	}
	digest := digestVaultBytes(capture)
	if !preparing && digest != stage.Launch.IdentitySHA256 {
		return nil, ErrWriterCustody
	}
	request.Purpose = pinPurpose
	request.LaunchPin = &LinuxVaultIdentityPinRequest{Roles: w.binding.Roles, Object: object}
	challenge, err := w.custody.approveLaunchPin(request, digest)
	if err != nil {
		return nil, err
	}
	snapshot, err := readX25519Capture(bytes.NewReader(ciphertext), capture, w.binding)
	snapshot, err = checkWriterGeneration(snapshot, err, intent.Proposed.Generation)
	if err == nil && preparing {
		stage.Identity = object
		stage.Launch = &vaultStageLaunchPin{
			Version: vaultStageLaunchPinVersion, Scope: w.binding.ScopeID, Roles: w.binding.Roles,
			Challenge: challenge, IdentitySHA256: digest,
		}
	}
	return snapshot, err
}

// LinuxVaultLaunchApproval carries no FDs. The bridge may use it only during
// the guarded check that supplied it; the stage challenge is not a launch token.
type LinuxVaultLaunchApproval struct {
	Binding        Binding
	Intent         VaultIntent
	IdentityObject LinuxVaultIdentityObject
	IdentitySHA256 string
}

func (LinuxVaultLaunchApproval) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted vault launch approval]")
}

// WithLaunchApproval runs the installed, authenticated owner-side CHECK bridge
// under the writer guard. The bridge must not reenter the writer or retain the
// selection. After START it must confirm exact child exit before returning; if
// that cannot be proved the process must be fenced for host termination and
// reap. A failed bridge cannot release or reacquire the scope in this process.
func (w *LinuxVaultWriter) WithLaunchApproval(installed Binding, enrollment VaultEnrollment, bridge func(LinuxVaultLaunchApproval) error) error {
	if bridge == nil || installed.ScopeID != w.binding.ScopeID || !slices.Equal(installed.Roles, w.binding.Roles) {
		return ErrWriterCustody
	}
	return w.withLocation(enrollment, func(a vaultAdmission, dir vaultDir) error {
		if a.Phase != established || a.Reservation != (VaultRevision{}) {
			return ErrWriterState
		}
		current, err := w.current(dir, enrollment)
		if err != nil || current != a.Recent {
			return ErrWriterState
		}
		stage, err := w.loadRecent(dir, a)
		if err != nil || stage.Launch == nil {
			return ErrWriterCustody
		}
		if err := verifyLaunchCiphertext(dir, current); err != nil {
			return err
		}
		w.owner.launchFenced = true
		if err := bridge(LinuxVaultLaunchApproval{
			Binding: Binding{ScopeID: w.binding.ScopeID, Roles: slices.Clone(w.binding.Roles)},
			Intent:  stage.Intent, IdentityObject: stage.Identity, IdentitySHA256: stage.Launch.IdentitySHA256,
		}); err != nil {
			return ErrWriterIndeterminate
		}
		w.owner.launchFenced = false
		return nil
	})
}

func verifyLaunchCiphertext(dir vaultDir, revision VaultRevision) error {
	bundle, err := dir.open(bundleName(revision.ID))
	if err != nil {
		return ErrWriterState
	}
	defer closeWriterHandle(bundle)
	hash := sha256.New()
	var digest [sha256.Size]byte
	if _, err := io.Copy(hash, &boundedReader{src: bundle, remaining: maxCiphertextBytes}); err != nil ||
		hex.EncodeToString(hash.Sum(digest[:0])) != revision.CiphertextSHA256 {
		return ErrWriterState
	}
	return nil
}
