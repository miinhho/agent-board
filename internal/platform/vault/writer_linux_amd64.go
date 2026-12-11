package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"filippo.io/age"
)

var (
	ErrWriterProfile       = errors.New("unqualified vault writer profile")
	ErrWriterState         = errors.New("vault writer requires enrolled, healthy control state")
	ErrWriterBusy          = errors.New("vault writer is busy")
	ErrWriterConflict      = errors.New("vault revision or enrollment changed")
	ErrWriterCustody       = errors.New("cannot establish vault identity custody")
	ErrWriterStorage       = errors.New("vault storage operation failed before active publication")
	ErrWriterIndeterminate = errors.New("vault publication outcome is indeterminate")
)

const (
	admissionName  = "admission"
	currentName    = "current"
	locationName   = "location"
	enrolledName   = "enrolled"
	pristine       = "pristine"
	reserved       = "reserved"
	established    = "established"
	recovering     = "recovering"
	unassigned     = "unassigned"
	identityMode   = "identity"
	passphraseMode = "passphrase"
)

// VaultEnrollment identifies one supervisor-approved, unique location within a scope.
type VaultEnrollment struct {
	Location   EntryID `json:"location"`
	Deployment EntryID `json:"deployment"`
}

// VaultRevision selects immutable leaves within one enrollment. The bundle leaf
// uses ID; Identity is empty only for explicitly selected passphrase mode.
type VaultRevision struct {
	ID               EntryID `json:"id"`
	Generation       uint64  `json:"generation"`
	Mode             string  `json:"mode"`
	Identity         EntryID `json:"identity,omitempty"`
	CiphertextSHA256 string  `json:"ciphertext_sha256"`
}

// VaultIntent contains no unlock material. Retain it before calling Activate.
// An empty Original is valid only for pristine enrollment or explicit recovery.
type VaultIntent struct {
	Enrollment VaultEnrollment `json:"enrollment"`
	Original   VaultRevision   `json:"original"`
	Proposed   VaultRevision   `json:"proposed"`
}

// VaultSelection reports the selection now, not a durability receipt for a past call.
type VaultSelection string

const (
	VaultProposedSelected VaultSelection = "proposed selected"
	VaultOriginalSelected VaultSelection = "original selected"
	VaultSelectionMissing VaultSelection = "no active revision"
	VaultOtherSelected    VaultSelection = "other revision selected; original outcome unknown"
)

type vaultAdmission struct {
	Version     int             `json:"version"`
	Scope       string          `json:"scope"`
	Roles       []string        `json:"roles"`
	Phase       string          `json:"phase"`
	Location    VaultEnrollment `json:"location"`
	Previous    VaultEnrollment `json:"previous"`
	Reservation VaultRevision   `json:"reservation"`
	Recent      VaultRevision   `json:"recent"`
}

type vaultEnrollmentUse struct {
	Location VaultEnrollment `json:"location"`
	Replaces VaultEnrollment `json:"replaces"`
}

type vaultStage struct {
	Intent   VaultIntent   `json:"intent"`
	Identity vaultObjectID `json:"identity"`
	Canceled bool          `json:"canceled"`
}

type vaultCurrent struct {
	Version    int             `json:"version"`
	Scope      string          `json:"scope"`
	Enrollment VaultEnrollment `json:"enrollment"`
	Revision   VaultRevision   `json:"revision"`
}

// LinuxVaultUnlock is populated only by the trusted maintenance caller. A
// passphrase comes from its protected prompt; a recipient is public. Identity
// authorization is obtained over the supervisor's authenticated custody channel.
type LinuxVaultUnlock struct {
	Passphrase []byte
	Recipient  *age.X25519Recipient
	Identity   EntryID
}

func (u LinuxVaultUnlock) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted vault unlock material]")
}

// LinuxVaultWriter is single-host and offline. The private lock and admission
// records must reside outside the individual locations that they fence.
type LinuxVaultWriter struct {
	control   vaultDir
	locations vaultDir
	binding   Binding
	owner     *vaultWriterOwner
	custody   *LinuxVaultCustodyChannel
	validate  func(*Snapshot) error
}

// Enroll consumes the supervisor-installed, durable unassigned record. It does
// not create the admission authority or revive a missing record.
func (w *LinuxVaultWriter) Enroll(location VaultEnrollment) error {
	if !validEnrollment(location) {
		return ErrWriterState
	}
	return w.withAdmission(func(a vaultAdmission) error {
		if a.Phase != unassigned {
			return ErrWriterConflict
		}
		return w.inLocation(location, func(dir vaultDir) error {
			if current, err := w.current(dir, location); err != nil || current != (VaultRevision{}) {
				return ErrWriterState
			}
			if err := dir.reserveEnrollment(vaultEnrollmentUse{Location: location}); err != nil {
				return err
			}
			a.Phase, a.Location = pristine, location
			return w.saveAdmission(a)
		})
	})
}

// BeginRecovery retires old before any mutation at replacement. If the fence
// has not become durable, a retry cannot activate replacement.
func (w *LinuxVaultWriter) BeginRecovery(old, replacement VaultEnrollment) error {
	if !validEnrollment(old) || !validEnrollment(replacement) || old.Location == replacement.Location {
		return ErrWriterState
	}
	return w.ownerOperation(true, func(a vaultAdmission) error {
		if a.Phase != established || a.Location != old || a.Reservation != (VaultRevision{}) {
			return ErrWriterConflict
		}
		return w.inLocation(replacement, func(dir vaultDir) error {
			if current, err := w.current(dir, replacement); err != nil || current != (VaultRevision{}) {
				return ErrWriterState
			}
			if err := dir.reserveEnrollment(vaultEnrollmentUse{Location: replacement, Replaces: old}); err != nil {
				return err
			}
			a.Phase, a.Previous, a.Location, a.Reservation, a.Recent = recovering, old, replacement, VaultRevision{}, VaultRevision{}
			return w.finishRecovery(a)
		})
	})
}

func (w *LinuxVaultWriter) PrepareInit(location VaultEnrollment, entries map[EntryID]Entry, target LinuxVaultUnlock) (VaultIntent, error) {
	return w.prepare(location, VaultRevision{}, target, func(_ vaultDir, _ VaultIntent, phase string) (*Snapshot, error) {
		if phase != pristine {
			return nil, ErrWriterConflict
		}
		return NewSnapshot(w.binding, 1, entries)
	}, nil)
}

func (w *LinuxVaultWriter) PrepareSet(location VaultEnrollment, original VaultRevision, ref Ref, value []byte, unlock LinuxVaultUnlock) (VaultIntent, error) {
	return w.prepare(location, original, unlock, func(dir vaultDir, intent VaultIntent, phase string) (*Snapshot, error) {
		if phase != established || original.Mode != intent.Proposed.Mode || original.Identity != intent.Proposed.Identity {
			return nil, ErrWriterConflict
		}
		prior, err := w.openRevision(dir, location, original, unlock)
		if err != nil {
			return nil, err
		}
		defer eraseSnapshot(prior)
		if entry, ok := prior.entries[ref.ID]; ok && entry.Type != ref.Type {
			return nil, ErrEntryType
		}
		if entry, ok := prior.entries[ref.ID]; ok {
			clear(entry.Value)
		}
		prior.entries[ref.ID] = Entry{Type: ref.Type, Value: bytes.Clone(value)}
		return NewSnapshot(w.binding, original.Generation+1, prior.entries)
	}, nil)
}

func (w *LinuxVaultWriter) PrepareRekey(location VaultEnrollment, original VaultRevision, old, target LinuxVaultUnlock) (VaultIntent, error) {
	return w.prepare(location, original, target, func(dir vaultDir, intent VaultIntent, phase string) (*Snapshot, error) {
		if phase != established || (original.Mode == identityMode && original.Identity == intent.Proposed.Identity) {
			return nil, ErrWriterConflict
		}
		prior, err := w.openRevision(dir, location, original, old)
		if err != nil {
			return nil, err
		}
		prior.generation++
		return prior, nil
	}, &old)
}

// VaultBackup is authenticated against independently trusted ciphertext inventory.
// Ciphertext is never plaintext and Unlock is not persisted with it.
type VaultBackup struct {
	Enrollment VaultEnrollment
	Revision   VaultRevision
	Ciphertext []byte
	Unlock     LinuxVaultUnlock
}

func (w *LinuxVaultWriter) PrepareRestore(location VaultEnrollment, original VaultRevision, backup VaultBackup, target LinuxVaultUnlock) (VaultIntent, error) {
	return w.prepare(location, original, target, func(dir vaultDir, _ VaultIntent, phase string) (*Snapshot, error) {
		if (phase != established && phase != recovering) || !validEnrollment(backup.Enrollment) || !validRevision(backup.Revision) ||
			len(backup.Ciphertext) > maxCiphertextBytes || digestVaultCiphertext(backup.Ciphertext) != backup.Revision.CiphertextSHA256 {
			return nil, ErrWriterState
		}
		if phase == established {
			if original.Mode != target.mode() || original.Identity != target.Identity {
				return nil, ErrWriterConflict
			}
			current, err := w.openRevision(dir, location, original, target)
			if err != nil {
				return nil, err
			}
			eraseSnapshot(current)
		}
		key, err := w.openUnlock(backup.Revision, backup.Unlock, currentIdentityRequest(w.binding.ScopeID, backup.Enrollment, backup.Revision))
		if err != nil {
			return nil, err
		}
		if key != nil {
			defer closeWriterHandle(key)
		}
		snapshot, err := readWriterSnapshot(backup.Ciphertext, backup.Revision, backup.Unlock, key, w.binding)
		if err != nil {
			return nil, err
		}
		snapshot.generation = max(original.Generation, backup.Revision.Generation) + 1
		return snapshot, nil
	}, nil)
}

func (w *LinuxVaultWriter) prepare(location VaultEnrollment, original VaultRevision, target LinuxVaultUnlock, next func(vaultDir, VaultIntent, string) (*Snapshot, error), denyOld *LinuxVaultUnlock) (VaultIntent, error) {
	var intent VaultIntent
	var identity vaultObjectID
	err := w.withLocation(location, func(a vaultAdmission, dir vaultDir) error {
		current, err := w.current(dir, location)
		if err != nil {
			return err
		}
		if current != original || (a.Phase == established && current == (VaultRevision{})) || a.Reservation != (VaultRevision{}) {
			return ErrWriterConflict
		}
		if original.Generation == math.MaxUint64 || target.mode() == "" {
			return ErrCredential
		}
		id, err := newVaultID()
		if err != nil {
			return err
		}
		intent = VaultIntent{Enrollment: location, Original: original, Proposed: VaultRevision{ID: id, Mode: target.mode(), Identity: target.Identity}}
		snapshot, err := next(dir, intent, a.Phase)
		if err != nil {
			return err
		}
		defer eraseSnapshot(snapshot)
		if snapshot.generation == 0 {
			return ErrInvalidSnapshot
		}
		if err := w.validate(snapshot); err != nil {
			return ErrInvalidSnapshot
		}
		intent.Proposed.Generation = snapshot.generation
		if err := dir.publish(bundleName(id), false, func(file *os.File) error {
			if target.mode() == identityMode {
				return SealX25519(file, snapshot, target.Recipient)
			}
			return SealPassphrase(file, snapshot, target.Passphrase)
		}, func(file *os.File) error {
			ciphertext, err := readWriterFile(file, maxCiphertextBytes)
			if err != nil {
				return err
			}
			intent.Proposed.CiphertextSHA256 = digestVaultCiphertext(ciphertext)
			key, err := w.openUnlock(intent.Proposed, target, intentIdentityRequest(w.binding.ScopeID, intent, VaultCustodyStage))
			if err != nil {
				return err
			}
			if key != nil {
				defer closeWriterHandle(key)
				identity, err = writerIdentityID(key)
				if err != nil {
					return err
				}
			}
			verified, err := readWriterSnapshot(ciphertext, intent.Proposed, target, key, w.binding)
			if err != nil {
				return err
			}
			eraseSnapshot(verified)
			if denyOld != nil {
				key, err := w.openUnlock(original, *denyOld, currentIdentityRequest(w.binding.ScopeID, location, original))
				if err != nil {
					return err
				}
				if key != nil {
					defer closeWriterHandle(key)
				}
				accepted, err := readWriterSnapshot(ciphertext, original, *denyOld, key, w.binding)
				eraseSnapshot(accepted)
				if !errors.Is(err, ErrUnlock) {
					return ErrCredential
				}
			}
			return nil
		}); err != nil {
			return err
		}
		return dir.saveRecord(intentName(id), vaultStage{Intent: intent, Identity: identity}, false)
	})
	if err != nil {
		// Preparing an orphan leaf cannot change active selection.
		if errors.Is(err, ErrWriterIndeterminate) {
			err = ErrWriterStorage
		}
		return VaultIntent{}, err
	}
	return intent, nil
}

// Activate is the only operation that changes the selected revision. It keeps
// newly authorized custody pinned through the active record and admission barriers.
func (w *LinuxVaultWriter) Activate(intent VaultIntent, target LinuxVaultUnlock) error {
	return w.publishIntent(intent, target, false)
}

// ResumePublication retries an exact reserved intent against its retained
// original or already-visible proposal, under explicit supervisor recovery.
func (w *LinuxVaultWriter) ResumePublication(intent VaultIntent, target LinuxVaultUnlock) error {
	return w.publishIntent(intent, target, true)
}

func (w *LinuxVaultWriter) publishIntent(intent VaultIntent, target LinuxVaultUnlock, resume bool) error {
	if !validIntent(intent) {
		return ErrWriterState
	}
	return w.locationOperation(intent.Enrollment, resume, func(a vaultAdmission, dir vaultDir) error {
		current, err := w.current(dir, intent.Enrollment)
		if err != nil {
			return err
		}
		if (resume && (a.Reservation != intent.Proposed || (current != intent.Proposed && current != intent.Original))) ||
			(!resume && (a.Reservation != (VaultRevision{}) || current != intent.Original)) ||
			(a.Phase == established && current == (VaultRevision{})) {
			return ErrWriterConflict
		}
		if (a.Phase == pristine || a.Phase == reserved) && intent.Proposed.Generation != 1 {
			return ErrWriterConflict
		}
		return w.withVerifiedStage(dir, intent, target, resume, func() error {
			if a.Reservation == (VaultRevision{}) {
				if a.Phase == pristine {
					a.Phase = reserved
				}
				a.Reservation = intent.Proposed
			}
			// A visible reservation may be the result of a failed control
			// directory barrier in the previous epoch.
			if err := w.saveAdmission(a); err != nil {
				return err
			}
			if err := w.publishCurrent(dir, intent.Enrollment, intent.Proposed, current != (VaultRevision{})); err != nil {
				return err
			}
			a.Phase, a.Reservation, a.Previous, a.Recent = established, VaultRevision{}, VaultEnrollment{}, intent.Proposed
			if w.finishRecovery(a) != nil {
				return ErrWriterIndeterminate
			}
			return nil
		})
	})
}

func (w *LinuxVaultWriter) withVerifiedStage(dir vaultDir, intent VaultIntent, target LinuxVaultUnlock, syncFile bool, publish func() error) error {
	stage, err := readWriterIntent(dir, intent)
	if err != nil || stage.Canceled {
		return ErrWriterConflict
	}
	ciphertext, err := w.readCiphertext(dir, intent.Proposed, syncFile)
	if err != nil {
		return err
	}
	key, err := w.openUnlock(intent.Proposed, target, intentIdentityRequest(w.binding.ScopeID, intent, VaultCustodyActivate))
	if err != nil {
		return err
	}
	if key != nil {
		defer closeWriterHandle(key)
		actual, err := writerIdentityID(key)
		if err != nil || actual != stage.Identity {
			return ErrWriterCustody
		}
	}
	snapshot, err := readWriterSnapshot(ciphertext, intent.Proposed, target, key, w.binding)
	if err != nil {
		return err
	}
	defer eraseSnapshot(snapshot)
	if err := w.validate(snapshot); err != nil {
		return ErrInvalidSnapshot
	}
	if err := dir.sync(); err != nil {
		return ErrWriterStorage
	}
	return publish()
}

func (w *LinuxVaultWriter) publishCurrent(dir vaultDir, enrollment VaultEnrollment, revision VaultRevision, replace bool) error {
	return dir.saveRecord(currentName, vaultCurrent{Version: 1, Scope: w.binding.ScopeID, Enrollment: enrollment, Revision: revision}, replace)
}

func (w *LinuxVaultWriter) Reconcile(intent VaultIntent) (VaultSelection, error) {
	if !validIntent(intent) {
		return "", ErrWriterState
	}
	var selection VaultSelection
	err := w.inspectAdmission(func(a vaultAdmission) error {
		if a.Phase == unassigned {
			selection = VaultSelectionMissing
			return nil
		}
		return w.inLocation(a.Location, func(dir vaultDir) error {
			current, err := w.current(dir, a.Location)
			if err != nil || (current == (VaultRevision{}) && a.Phase == established) {
				return ErrWriterState
			}
			switch {
			case current == (VaultRevision{}):
				selection = VaultSelectionMissing
			case a.Location == intent.Enrollment && current == intent.Proposed:
				selection = VaultProposedSelected
			case a.Location == intent.Enrollment && current == intent.Original:
				selection = VaultOriginalSelected
			default:
				selection = VaultOtherSelected
			}
			return nil
		})
	})
	return selection, err
}

// CancelPublication clears an ordinary reservation only if its exact original
// revision is still selected and the supervisor has re-established healthy
// storage. The one-shot init/recovery reservation cannot be recycled this way.
func (w *LinuxVaultWriter) CancelPublication(intent VaultIntent, originalUnlock LinuxVaultUnlock) error {
	if !validIntent(intent) || intent.Original == (VaultRevision{}) {
		return ErrWriterState
	}
	return w.locationOperation(intent.Enrollment, true, func(a vaultAdmission, dir vaultDir) error {
		current, err := w.current(dir, intent.Enrollment)
		if err != nil {
			return err
		}
		if a.Phase != established || a.Reservation != intent.Proposed || current != intent.Original {
			return ErrWriterConflict
		}
		stage, err := readWriterIntent(dir, intent)
		if err != nil {
			return err
		}
		original, err := w.loadRecent(dir, a)
		if err != nil || original.Proposed != current {
			return ErrWriterState
		}
		return w.withVerifiedStage(dir, original, originalUnlock, true, func() error {
			record := vaultCurrent{Version: 1, Scope: w.binding.ScopeID, Enrollment: intent.Enrollment, Revision: current}
			if err := dir.saveRecord(currentName, record, true); err != nil {
				return err
			}
			// Durably invalidate the exact receipt before releasing its reservation.
			stage.Canceled = true
			if err := dir.saveRecord(intentName(intent.Proposed.ID), stage, true); err != nil {
				return err
			}
			a.Reservation = VaultRevision{}
			return w.finishRecovery(a)
		})
	})
}

// ActiveRevision returns an immutable selector; the trusted launcher maps it to
// its pinned roots and passes those paths to the platform's custody reader.
func (w *LinuxVaultWriter) ActiveRevision(location VaultEnrollment) (VaultRevision, error) {
	var selected VaultRevision
	err := w.withLocation(location, func(a vaultAdmission, dir vaultDir) error {
		var err error
		selected, err = w.current(dir, location)
		if selected != a.Recent {
			return ErrWriterState
		}
		if err != nil || a.Phase != established || a.Reservation != (VaultRevision{}) || selected == (VaultRevision{}) {
			return ErrWriterState
		}
		_, err = w.ciphertext(dir, selected)
		return err
	})
	if err != nil {
		return VaultRevision{}, err
	}
	return selected, nil
}

func (w *LinuxVaultWriter) ReadMetadata(location VaultEnrollment, revision VaultRevision, unlock LinuxVaultUnlock) (Metadata, error) {
	var metadata Metadata
	err := w.withLocation(location, func(a vaultAdmission, dir vaultDir) error {
		if a.Phase != established {
			return ErrWriterState
		}
		snapshot, err := w.openRevision(dir, location, revision, unlock)
		if err != nil {
			return err
		}
		defer eraseSnapshot(snapshot)
		metadata = snapshot.Metadata()
		return nil
	})
	return metadata, err
}

// Backup exclusively writes the selected authenticated ciphertext to a caller's
// trusted backup directory and commits that directory before reporting success.
func (w *LinuxVaultWriter) Backup(location VaultEnrollment, revision VaultRevision, unlock LinuxVaultUnlock, destination *os.File, name EntryID) error {
	if !validID(name) {
		return ErrWriterState
	}
	backup, err := w.control.profile.directory(destination, w.control.owner, w.control.gid)
	if err != nil {
		return err
	}
	return w.withLocation(location, func(a vaultAdmission, dir vaultDir) error {
		if a.Phase != established {
			return ErrWriterState
		}
		ciphertext, err := w.ciphertext(dir, revision)
		if err != nil {
			return err
		}
		key, err := w.openUnlock(revision, unlock, currentIdentityRequest(w.binding.ScopeID, location, revision))
		if err != nil {
			return err
		}
		if key != nil {
			defer closeWriterHandle(key)
		}
		snapshot, err := readWriterSnapshot(ciphertext, revision, unlock, key, w.binding)
		if err != nil {
			return err
		}
		eraseSnapshot(snapshot)
		return backup.publish("backup-"+string(name)+".age", false, func(file *os.File) error {
			_, err := file.Write(ciphertext)
			return err
		}, nil)
	})
}

func (w *LinuxVaultWriter) openRevision(dir vaultDir, location VaultEnrollment, revision VaultRevision, unlock LinuxVaultUnlock) (*Snapshot, error) {
	ciphertext, err := w.ciphertext(dir, revision)
	if err != nil {
		return nil, err
	}
	key, err := w.openUnlock(revision, unlock, currentIdentityRequest(w.binding.ScopeID, location, revision))
	if err != nil {
		return nil, err
	}
	if key != nil {
		defer closeWriterHandle(key)
	}
	return readWriterSnapshot(ciphertext, revision, unlock, key, w.binding)
}

func (w *LinuxVaultWriter) openUnlock(revision VaultRevision, unlock LinuxVaultUnlock, request LinuxVaultCustodyRequest) (*os.File, error) {
	if revision.Mode == passphraseMode && unlock.Identity == "" && validPassphrase(unlock.Passphrase) {
		return nil, nil
	}
	if revision.Mode != identityMode || unlock.Identity != revision.Identity || w.custody == nil || len(unlock.Passphrase) != 0 {
		return nil, ErrCredential
	}
	return w.custody.authorize(request)
}

func (w *LinuxVaultWriter) ciphertext(dir vaultDir, revision VaultRevision) ([]byte, error) {
	return w.readCiphertext(dir, revision, false)
}

func (w *LinuxVaultWriter) readCiphertext(dir vaultDir, revision VaultRevision, syncFile bool) ([]byte, error) {
	if !validRevision(revision) {
		return nil, ErrWriterState
	}
	file, err := dir.open(bundleName(revision.ID))
	if err != nil {
		return nil, ErrWriterState
	}
	defer closeWriterHandle(file)
	if syncFile && file.Sync() != nil {
		return nil, ErrWriterStorage
	}
	data, err := readWriterFile(file, maxCiphertextBytes)
	if err != nil || digestVaultCiphertext(data) != revision.CiphertextSHA256 {
		return nil, ErrWriterState
	}
	return data, nil
}

func (w *LinuxVaultWriter) current(dir vaultDir, location VaultEnrollment) (VaultRevision, error) {
	var current vaultCurrent
	err := dir.loadRecord(currentName, &current)
	if errors.Is(err, os.ErrNotExist) {
		return VaultRevision{}, nil
	}
	if err != nil || current.Version != 1 || current.Scope != w.binding.ScopeID || current.Enrollment != location || !validRevision(current.Revision) {
		return VaultRevision{}, ErrWriterState
	}
	return current.Revision, nil
}

func (w *LinuxVaultWriter) saveAdmission(a vaultAdmission) error {
	return w.control.saveRecord(admissionName, a, true)
}

func (w *LinuxVaultWriter) loadRecent(dir vaultDir, a vaultAdmission) (VaultIntent, error) {
	var stage vaultStage
	if !validRevision(a.Recent) || dir.loadRecord(intentName(a.Recent.ID), &stage) != nil ||
		!validIntent(stage.Intent) || stage.Intent.Enrollment != a.Location || stage.Intent.Proposed != a.Recent || stage.Canceled {
		return VaultIntent{}, ErrWriterState
	}
	return stage.Intent, nil
}

func (w *LinuxVaultWriter) withLocation(location VaultEnrollment, action func(vaultAdmission, vaultDir) error) error {
	return w.locationOperation(location, false, action)
}

func (w *LinuxVaultWriter) locationOperation(location VaultEnrollment, recovery bool, action func(vaultAdmission, vaultDir) error) error {
	return w.ownerOperation(recovery, func(a vaultAdmission) error {
		if !validEnrollment(location) || a.Location != location {
			return ErrWriterConflict
		}
		return w.inLocation(location, func(dir vaultDir) error { return action(a, dir) })
	})
}

func (w *LinuxVaultWriter) inLocation(location VaultEnrollment, action func(vaultDir) error) error {
	dir, err := w.locations.child(string(location.Location))
	if err != nil {
		return err
	}
	defer closeWriterHandle(dir.file)
	return dir.lock(func() error {
		var marker VaultEnrollment
		if err := dir.loadRecord(locationName, &marker); err != nil || marker != location {
			return ErrWriterState
		}
		return action(dir)
	})
}

func (a vaultAdmission) valid() bool {
	if a.Version != 1 || (a.Phase != established && a.Recent != (VaultRevision{})) {
		return false
	}
	switch a.Phase {
	case unassigned:
		return a.Location == (VaultEnrollment{}) && a.Previous == (VaultEnrollment{}) && a.Reservation == (VaultRevision{})
	case pristine:
		return validEnrollment(a.Location) && a.Previous == (VaultEnrollment{}) && a.Reservation == (VaultRevision{})
	case established:
		return validEnrollment(a.Location) && a.Previous == (VaultEnrollment{}) && validRevision(a.Recent) &&
			(a.Reservation == (VaultRevision{}) || validRevision(a.Reservation))
	case reserved:
		return validEnrollment(a.Location) && a.Previous == (VaultEnrollment{}) && validRevision(a.Reservation)
	case recovering:
		return validEnrollment(a.Location) && validEnrollment(a.Previous) && a.Location.Location != a.Previous.Location &&
			(a.Reservation == (VaultRevision{}) || validRevision(a.Reservation))
	default:
		return false
	}
}

func validEnrollment(location VaultEnrollment) bool {
	return validID(location.Location) && validID(location.Deployment)
}

func validRevision(revision VaultRevision) bool {
	return validID(revision.ID) && revision.Generation > 0 && len(revision.CiphertextSHA256) == 64 && isLowerHex(revision.CiphertextSHA256) &&
		((revision.Mode == identityMode && validID(revision.Identity)) || (revision.Mode == passphraseMode && revision.Identity == ""))
}

func isLowerHex(s string) bool {
	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func validIntent(intent VaultIntent) bool {
	return validEnrollment(intent.Enrollment) && validRevision(intent.Proposed) &&
		(intent.Original == (VaultRevision{}) || (validRevision(intent.Original) && intent.Original.ID != intent.Proposed.ID && intent.Original.Generation < intent.Proposed.Generation))
}

func (u LinuxVaultUnlock) mode() string {
	if validID(u.Identity) && u.Recipient != nil && len(u.Passphrase) == 0 {
		return identityMode
	}
	if u.Identity == "" && u.Recipient == nil && validPassphrase(u.Passphrase) {
		return passphraseMode
	}
	return ""
}

func readWriterSnapshot(ciphertext []byte, revision VaultRevision, unlock LinuxVaultUnlock, key *os.File, binding Binding) (*Snapshot, error) {
	var snapshot *Snapshot
	var err error
	if key != nil {
		snapshot, err = ReadX25519(bytes.NewReader(ciphertext), key, binding)
	} else {
		snapshot, err = ReadPassphrase(bytes.NewReader(ciphertext), unlock.Passphrase, binding)
	}
	if err != nil {
		return nil, err
	}
	if snapshot.generation != revision.Generation {
		eraseSnapshot(snapshot)
		return nil, ErrInvalidSnapshot
	}
	return snapshot, nil
}

func digestVaultCiphertext(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func bundleName(id EntryID) string { return "bundle-" + string(id) + ".age" }

func intentName(id EntryID) string { return "intent-" + string(id) }

func readWriterIntent(dir vaultDir, expected VaultIntent) (vaultStage, error) {
	var saved vaultStage
	if err := dir.loadRecord(intentName(expected.Proposed.ID), &saved); err != nil || saved.Intent != expected ||
		(expected.Proposed.Mode == identityMode) != (saved.Identity != (vaultObjectID{})) {
		return vaultStage{}, ErrWriterConflict
	}
	return saved, nil
}

func eraseSnapshot(snapshot *Snapshot) {
	if snapshot == nil {
		return
	}
	for _, entry := range snapshot.entries {
		clear(entry.Value)
	}
}

func parseVaultRecord(data []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(value) != nil || decoder.Decode(new(any)) != io.EOF {
		return ErrWriterState
	}
	// The only records we accept are canonical records produced by this writer.
	canonical, err := json.Marshal(value)
	if err != nil || !bytes.Equal(data, canonical) {
		return ErrWriterState
	}
	return nil
}

func closeWriterHandle(handle io.Closer) { _ = handle.Close() }
