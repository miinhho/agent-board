package vault

import (
	"os"
	"slices"
)

type vaultReceipt struct {
	Scope  string      `json:"scope"`
	Roles  []string    `json:"roles"`
	Intent VaultIntent `json:"intent"`
}

// RetainIntent publishes an immutable receipt before active publication. The
// maintenance caller owns a separately enrolled directory and keeps both the
// last committed and proposed receipts for recovery.
func (w *LinuxVaultWriter) RetainIntent(intent VaultIntent, receipts *os.File) error {
	if !validIntent(intent) {
		return ErrWriterState
	}
	dir, err := w.control.profile.directory(receipts, w.control.owner, w.control.gid)
	if err != nil {
		return err
	}
	return w.withLocation(intent.Enrollment, func(a vaultAdmission, location vaultDir) error {
		current, err := w.current(location, a.Location)
		if err != nil {
			return err
		}
		if current != intent.Original || a.Reservation != (VaultRevision{}) {
			return ErrWriterConflict
		}
		stage, err := w.readWriterIntent(location, intent)
		if err != nil || stage.Canceled {
			return ErrWriterConflict
		}
		name := receiptName(intent.Proposed.ID)
		receipt := vaultReceipt{Scope: w.binding.ScopeID, Roles: w.binding.Roles, Intent: intent}
		err = dir.saveRecord(name, receipt, false)
		if err == ErrWriterConflict {
			// If the caller lost the receipt acknowledgement, verify the exact
			// leaf and re-establish its directory barrier before accepting it.
			previous, loadErr := w.loadRetainedIntent(intent.Proposed.ID, dir, true)
			if loadErr != nil || previous != intent {
				return ErrWriterConflict
			}
			err = dir.sync()
		}
		if err != nil {
			// Even an indeterminate receipt did not publish an active revision.
			return ErrWriterStorage
		}
		return nil
	})
}

// ReadRetainedIntent reads a supervisor-selected receipt before an epoch is
// reattested. It is evidence of the prepared intent, not of active publication.
func (w *LinuxVaultWriter) ReadRetainedIntent(id EntryID, receipts *os.File) (VaultIntent, error) {
	if !validID(id) {
		return VaultIntent{}, ErrWriterState
	}
	dir, err := w.control.profile.directory(receipts, w.control.owner, w.control.gid)
	if err != nil {
		return VaultIntent{}, err
	}
	return w.loadRetainedIntent(id, dir, false)
}

func (w *LinuxVaultWriter) loadRetainedIntent(id EntryID, dir vaultDir, sync bool) (VaultIntent, error) {
	file, err := dir.open(receiptName(id))
	if err != nil {
		return VaultIntent{}, ErrWriterState
	}
	defer closeWriterHandle(file)
	data, err := readWriterFile(file, maxVaultRecord)
	var receipt vaultReceipt
	if err != nil || parseVaultRecord(data, &receipt) != nil || receipt.Scope != w.binding.ScopeID ||
		!slices.Equal(receipt.Roles, w.binding.Roles) || !validIntent(receipt.Intent) || receipt.Intent.Proposed.ID != id {
		return VaultIntent{}, ErrWriterState
	}
	if sync && file.Sync() != nil {
		return VaultIntent{}, ErrWriterStorage
	}
	return receipt.Intent, nil
}

// LoadBackup reads encrypted bytes under the exact retained inventory. It
// authenticates the content digest; VerifyBackup checks the separate unlock.
func (w *LinuxVaultWriter) LoadBackup(receipt VaultIntent, backups *os.File, unlock VaultUnlock) (VaultBackup, error) {
	if !validIntent(receipt) {
		return VaultBackup{}, ErrWriterState
	}
	dir, err := w.control.profile.directory(backups, w.control.owner, w.control.gid)
	if err != nil {
		return VaultBackup{}, err
	}
	file, err := dir.open("backup-" + string(receipt.Proposed.ID) + ".age")
	if err != nil {
		return VaultBackup{}, ErrWriterStorage
	}
	defer closeWriterHandle(file)
	data, err := readWriterFile(file, maxCiphertextBytes)
	if err != nil || digestVaultBytes(data) != receipt.Proposed.CiphertextSHA256 {
		return VaultBackup{}, ErrWriterState
	}
	return VaultBackup{Enrollment: receipt.Enrollment, Revision: receipt.Proposed, Ciphertext: data, Unlock: unlock}, nil
}

func receiptName(id EntryID) string { return "receipt-" + string(id) + ".json" }
