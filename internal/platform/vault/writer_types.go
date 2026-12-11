package vault

import (
	"errors"
	"fmt"
	"io"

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

// A stage approval is deliberately not permission to activate it.
const (
	VaultCustodyRead                = "read"
	VaultCustodyStage               = "stage"
	VaultCustodyActivate            = "activate"
	VaultCustodyStageLaunchPin      = "stage-launch-pin-v1"
	VaultCustodyRevalidateLaunchPin = "revalidate-launch-pin-v1"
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

// VaultIntent contains no unlock material. Retain it before activation.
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

// VaultUnlock is populated only by the trusted maintenance caller. A passphrase
// comes from its protected prompt; the public recipient does not confer access
// to the custodian's private identity.
type VaultUnlock struct {
	Passphrase []byte
	Recipient  *age.X25519Recipient
	Identity   EntryID
}

func (VaultUnlock) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted vault unlock material]")
}

// VaultBackup is authenticated against independently trusted ciphertext inventory.
// Ciphertext is never plaintext and Unlock is not persisted with it.
type VaultBackup struct {
	Enrollment VaultEnrollment
	Revision   VaultRevision
	Ciphertext []byte
	Unlock     VaultUnlock
}
