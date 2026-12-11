package vault

import (
	"errors"
	"slices"
	"sync"

	"golang.org/x/sys/unix"
)

type vaultWriterOwner struct {
	mu           sync.Mutex
	lockFD       int
	ready        bool
	poisoned     bool
	launchFenced bool
}

// Hold the scope lock on an independent CLOEXEC descriptor for the lifetime
// of the supervisor. Location locks are acquired only inside that epoch.
func (w *LinuxVaultWriter) holdOwner() error {
	lock, err := w.control.acquireLock()
	if err != nil {
		return err
	}
	defer closeWriterHandle(lock)
	// A fenced owner may become unreachable before the host reaps it. Keep
	// the flock on a raw descriptor that has no Go finalizer.
	fd, err := unix.FcntlInt(lock.Fd(), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return ErrWriterStorage
	}
	w.owner = &vaultWriterOwner{lockFD: fd}
	return nil
}

// Close ends the epoch. No selector or writer remains authorized through this
// handle. The supervisor never transfers the epoch handle to operator clients.
func (w *LinuxVaultWriter) Close() error {
	o := w.owner
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.launchFenced {
		return ErrWriterIndeterminate
	}
	if o.lockFD < 0 {
		return nil
	}
	fd := o.lockFD
	o.lockFD = -1
	return unix.Close(fd)
}

func (w *LinuxVaultWriter) loadAdmission() (vaultAdmission, error) {
	var a vaultAdmission
	if err := w.control.loadRecord(admissionName, &a); err != nil || a.Scope != w.binding.ScopeID ||
		!slices.Equal(a.Roles, w.binding.Roles) || !a.valid() {
		return vaultAdmission{}, ErrWriterState
	}
	return a, nil
}

func (w *LinuxVaultWriter) withAdmission(action func(vaultAdmission) error) error {
	return w.ownerOperation(false, action)
}

func (w *LinuxVaultWriter) ownerOperation(recovery bool, action func(vaultAdmission) error) error {
	return w.inspectAdmission(func(a vaultAdmission) error {
		o := w.owner
		if o.poisoned || (!o.ready && !recovery) {
			return ErrWriterState
		}
		err := action(a)
		if errors.Is(err, ErrWriterIndeterminate) {
			o.poisoned = true
		}
		return err
	})
}

func (w *LinuxVaultWriter) inspectAdmission(action func(vaultAdmission) error) error {
	o := w.owner
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.lockFD < 0 || o.launchFenced {
		return ErrWriterState
	}
	a, err := w.loadAdmission()
	if err != nil {
		return err
	}
	return action(a)
}

// RecoverAuthority explicitly reattests an exact known stable revision on
// qualified healthy storage after starting a new supervisor. If there is an
// outstanding reservation, use exact ResumePublication or CancelPublication.
// For unassigned/pristine/recovering without any published revision, intent
// must be nil and expected must identify that explicitly known enrollment.
func (w *LinuxVaultWriter) RecoverAuthority(expected VaultEnrollment, intent *VaultIntent, unlock LinuxVaultUnlock) error {
	return w.ownerOperation(true, func(a vaultAdmission) error {
		if a.Location != expected || a.Reservation != (VaultRevision{}) {
			return ErrWriterConflict
		}
		if a.Phase == unassigned {
			if intent != nil {
				return ErrWriterConflict
			}
			return w.finishRecovery(a)
		}
		return w.inLocation(expected, func(dir vaultDir) error {
			selected, err := w.current(dir, expected)
			if err != nil {
				return err
			}
			if a.Phase != established {
				if intent != nil || selected != (VaultRevision{}) {
					return ErrWriterState
				}
				return w.finishRecovery(a)
			}
			if intent == nil || !validIntent(*intent) || intent.Enrollment != expected || selected != intent.Proposed || a.Recent != intent.Proposed {
				return ErrWriterConflict
			}
			return w.withVerifiedStage(dir, *intent, unlock, true, func() error {
				if err := w.publishCurrent(dir, a.Location, selected, true); err != nil {
					return err
				}
				return w.finishRecovery(a)
			})
		})
	})
}

func (w *LinuxVaultWriter) finishRecovery(a vaultAdmission) error {
	if err := w.saveAdmission(a); err != nil {
		return err
	}
	w.owner.ready = true
	return nil
}
