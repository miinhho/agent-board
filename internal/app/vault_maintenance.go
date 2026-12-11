package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/miinhho/agent-board/internal/platform/secretinput"
	"github.com/miinhho/agent-board/internal/platform/vault"
)

const maxVaultValueBytes = 64 << 10

var errVaultArguments = errors.New("invalid vault arguments")

// The same command workflow uses durable writer operations, not local paths,
// account IDs or a particular filesystem's publication primitives.
type vaultMaintenanceWriter interface {
	NewLocation(vault.EntryID) (vault.VaultEnrollment, error)
	Enroll(vault.VaultEnrollment) error
	RecoverAuthority(vault.VaultEnrollment, *vault.VaultIntent, vault.VaultUnlock) error
	PrepareInit(vault.VaultEnrollment, map[vault.EntryID]vault.Entry, vault.VaultUnlock) (vault.VaultIntent, error)
	PrepareSet(vault.VaultEnrollment, vault.VaultRevision, vault.Ref, []byte, vault.VaultUnlock) (vault.VaultIntent, error)
	PrepareRekey(vault.VaultEnrollment, vault.VaultRevision, vault.VaultUnlock, vault.VaultUnlock) (vault.VaultIntent, error)
	PrepareRestore(vault.VaultEnrollment, vault.VaultRevision, vault.VaultBackup, vault.VaultUnlock) (vault.VaultIntent, error)
	RetainIntent(vault.VaultIntent, *os.File) error
	ReadRetainedIntent(vault.EntryID, *os.File) (vault.VaultIntent, error)
	Activate(vault.VaultIntent, vault.VaultUnlock) error
	Reconcile(vault.VaultIntent) (vault.VaultSelection, error)
	ResumePublication(vault.VaultIntent, vault.VaultUnlock) error
	CancelPublication(vault.VaultIntent, vault.VaultUnlock) error
	ReadMetadata(vault.VaultEnrollment, vault.VaultRevision, vault.VaultUnlock) (vault.Metadata, error)
	Backup(vault.VaultEnrollment, vault.VaultRevision, vault.VaultUnlock, *os.File, vault.EntryID) error
	LoadBackup(vault.VaultIntent, *os.File, vault.VaultUnlock) (vault.VaultBackup, error)
}

type vaultMaintenance struct {
	deployment vault.EntryID
	plan       bootstrapPlan
	readPublic func() (bootstrapInputs, error)
	writer     vaultMaintenanceWriter
	receipts   *os.File
	backups    *os.File
	recipient  func(vault.EntryID) (vault.VaultUnlock, error)
	install    func() error
	close      func()
}

// RunVaultMaintenance returns only a refusal category. Successful output is
// limited to exact enrollment and receipt identifiers or snapshot metadata.
func RunVaultMaintenance(ctx context.Context, args []string, out io.Writer) string {
	err := runVaultMaintenance(ctx, args, out)
	switch {
	case errors.Is(err, errVaultArguments):
		return "arguments-invalid"
	case errors.Is(err, vault.ErrWriterConflict):
		return "revision-conflict"
	case errors.Is(err, vault.ErrWriterBusy):
		return "writer-busy"
	case errors.Is(err, vault.ErrWriterState):
		return "writer-state"
	case errors.Is(err, vault.ErrWriterIndeterminate):
		return "publication-indeterminate"
	case errors.Is(err, vault.ErrWriterStorage):
		return "writer-storage"
	case errors.Is(err, vault.ErrWriterProfile), errors.Is(err, vault.ErrWriterCustody):
		return "secret-custody"
	case errors.Is(err, secretinput.ErrUnavailable), errors.Is(err, secretinput.ErrAborted),
		errors.Is(err, secretinput.ErrTooLong), errors.Is(err, context.Canceled):
		return "protected-input"
	default:
		return bootstrapFailureCategory(err)
	}
}

func runVaultMaintenance(ctx context.Context, args []string, out io.Writer) error {
	if !validVaultCommand(args) {
		return errVaultArguments
	}
	if args[0] == "custody-new-key" || args[0] == "custody-listen" {
		return runVaultCustodian(ctx, args[0], out)
	}
	purpose := "maintenance"
	if args[0] == "install-authority" {
		purpose = "install"
	}
	m, err := openVaultMaintenance(ctx, purpose)
	if err != nil {
		return err
	}
	defer m.close()
	if args[0] == "install-authority" {
		return m.install()
	}
	return m.run(ctx, args, json.NewEncoder(out))
}

func validVaultCommand(args []string) bool {
	if len(args) == 0 {
		return false
	}
	id := func(i int) bool { return validBootstrapHexID(args[i]) }
	target := func(i int) bool { return args[i] == "passphrase" || id(i) }
	switch args[0] {
	case "install-authority", "new-location", "custody-new-key", "custody-listen":
		return len(args) == 1
	case "enroll", "list", "backup", "reconcile", "resume", "cancel":
		return len(args) == 2 && id(1)
	case "init", "rekey":
		return len(args) == 3 && id(1) && target(2)
	case "restore":
		return len(args) == 3 && id(1) && id(2)
	case "publish":
		return len(args) == 3 && (args[1] == "pristine" || id(1)) && id(2)
	case "set":
		return len(args) == 4 && id(1) && id(2) && vault.EntryType(args[3]).Valid()
	default:
		return false
	}
}

func (m *vaultMaintenance) run(ctx context.Context, args []string, out *json.Encoder) error {
	id := func(i int) vault.EntryID { return vault.EntryID(args[i]) }
	switch args[0] {
	case "new-location":
		if err := m.writer.RecoverAuthority(vault.VaultEnrollment{}, nil, vault.VaultUnlock{}); err != nil {
			return err
		}
		location, err := m.writer.NewLocation(m.deployment)
		if err != nil {
			return err
		}
		return out.Encode(location)
	case "enroll":
		location := vault.VaultEnrollment{Deployment: m.deployment, Location: id(1)}
		if err := m.writer.RecoverAuthority(vault.VaultEnrollment{}, nil, vault.VaultUnlock{}); err != nil {
			return err
		}
		return m.writer.Enroll(location)
	case "init":
		location := vault.VaultEnrollment{Deployment: m.deployment, Location: id(1)}
		if err := m.writer.RecoverAuthority(location, nil, vault.VaultUnlock{}); err != nil {
			return err
		}
		target, err := m.targetUnlock(ctx, args[2])
		if err != nil {
			return err
		}
		defer clear(target.Passphrase)
		entries, err := m.initialEntries(ctx)
		if err != nil {
			return err
		}
		defer clearVaultEntries(entries)
		intent, err := m.writer.PrepareInit(location, entries, target)
		return m.reportPrepared(out, intent, err)
	case "publish":
		return m.publish(ctx, args[1], id(2))
	case "reconcile", "resume", "cancel":
		return m.recoverPublication(ctx, args[0], id(1), out)
	default:
		return m.changeOrRead(ctx, args, out)
	}
}

func (m *vaultMaintenance) receipt(id vault.EntryID) (vault.VaultIntent, error) {
	intent, err := m.writer.ReadRetainedIntent(id, m.receipts)
	if err == nil && intent.Enrollment.Deployment != m.deployment {
		return vault.VaultIntent{}, vault.ErrWriterConflict
	}
	return intent, err
}

func (m *vaultMaintenance) reportPrepared(out *json.Encoder, intent vault.VaultIntent, err error) error {
	if err != nil {
		return err
	}
	if err := m.writer.RetainIntent(intent, m.receipts); err != nil {
		return err
	}
	// This is a preparation receipt, not an activation acknowledgement.
	return out.Encode(intent)
}

func (m *vaultMaintenance) publish(ctx context.Context, base string, proposal vault.EntryID) error {
	intent, err := m.receipt(proposal)
	if err != nil {
		return err
	}
	var target vault.VaultUnlock
	if base == "pristine" {
		if intent.Original != (vault.VaultRevision{}) {
			return vault.ErrWriterConflict
		}
		if err := m.writer.RecoverAuthority(intent.Enrollment, nil, vault.VaultUnlock{}); err != nil {
			return err
		}
	} else {
		prior, err := m.receipt(vault.EntryID(base))
		if err != nil {
			return err
		}
		if prior.Enrollment != intent.Enrollment || prior.Proposed != intent.Original {
			return vault.ErrWriterConflict
		}
		unlock, err := m.revisionUnlock(ctx, prior.Proposed, "Current vault passphrase: ")
		if err != nil {
			return err
		}
		defer clear(unlock.Passphrase)
		if err := m.writer.RecoverAuthority(intent.Enrollment, &prior, unlock); err != nil {
			return err
		}
		if prior.Proposed.Mode == "identity" && prior.Proposed.Identity == intent.Proposed.Identity {
			target = unlock
		}
	}
	if err := m.writer.RetainIntent(intent, m.receipts); err != nil {
		return err
	}
	if target.Recipient == nil {
		target, err = m.revisionUnlock(ctx, intent.Proposed, "Proposed vault passphrase: ")
		if err != nil {
			return err
		}
		defer clear(target.Passphrase)
	}
	return m.writer.Activate(intent, target)
}

func (m *vaultMaintenance) recoverPublication(ctx context.Context, action string, id vault.EntryID, out *json.Encoder) error {
	intent, err := m.receipt(id)
	if err != nil {
		return err
	}
	if action == "reconcile" {
		selection, err := m.writer.Reconcile(intent)
		if err != nil {
			return err
		}
		return out.Encode(selection)
	}
	if action == "cancel" {
		unlock, err := m.revisionUnlock(ctx, intent.Original, "Current vault passphrase: ")
		if err != nil {
			return err
		}
		defer clear(unlock.Passphrase)
		return m.writer.CancelPublication(intent, unlock)
	}
	unlock, err := m.revisionUnlock(ctx, intent.Proposed, "Proposed vault passphrase: ")
	if err != nil {
		return err
	}
	defer clear(unlock.Passphrase)
	return m.writer.ResumePublication(intent, unlock)
}

func (m *vaultMaintenance) changeOrRead(ctx context.Context, args []string, out *json.Encoder) error {
	prior, err := m.receipt(vault.EntryID(args[1]))
	if err != nil {
		return err
	}
	current := prior.Proposed
	unlock, err := m.revisionUnlock(ctx, current, "Current vault passphrase: ")
	if err != nil {
		return err
	}
	defer clear(unlock.Passphrase)
	if err := m.writer.RecoverAuthority(prior.Enrollment, &prior, unlock); err != nil {
		return err
	}
	switch args[0] {
	case "list":
		metadata, err := m.writer.ReadMetadata(prior.Enrollment, current, unlock)
		if err != nil {
			return err
		}
		return out.Encode(metadata)
	case "backup":
		return m.writer.Backup(prior.Enrollment, current, unlock, m.backups, current.ID)
	case "set":
		ref := vault.Ref{ID: vault.EntryID(args[2]), Type: vault.EntryType(args[3])}
		value, err := readVaultValue(ctx, ref)
		if err != nil {
			return err
		}
		defer clear(value)
		intent, err := m.writer.PrepareSet(prior.Enrollment, current, ref, value, unlock)
		return m.reportPrepared(out, intent, err)
	case "rekey":
		target, err := m.targetUnlock(ctx, args[2])
		if err != nil {
			return err
		}
		defer clear(target.Passphrase)
		intent, err := m.writer.PrepareRekey(prior.Enrollment, current, unlock, target)
		return m.reportPrepared(out, intent, err)
	case "restore":
		archived, err := m.receipt(vault.EntryID(args[2]))
		if err != nil {
			return err
		}
		archiveUnlock, err := m.revisionUnlock(ctx, archived.Proposed, "Backup vault passphrase: ")
		if err != nil {
			return err
		}
		defer clear(archiveUnlock.Passphrase)
		backup, err := m.writer.LoadBackup(archived, m.backups, archiveUnlock)
		if err != nil {
			return err
		}
		intent, err := m.writer.PrepareRestore(prior.Enrollment, current, backup, unlock)
		return m.reportPrepared(out, intent, err)
	}
	return errVaultArguments
}

func (m *vaultMaintenance) revisionUnlock(ctx context.Context, revision vault.VaultRevision, prompt string) (vault.VaultUnlock, error) {
	switch revision.Mode {
	case "identity":
		return m.recipient(revision.Identity)
	case "passphrase":
		pass, err := secretinput.Read(ctx, prompt, 4096)
		return vault.VaultUnlock{Passphrase: pass}, err
	default:
		return vault.VaultUnlock{}, vault.ErrCredential
	}
}

func (m *vaultMaintenance) targetUnlock(ctx context.Context, target string) (vault.VaultUnlock, error) {
	if target != "passphrase" {
		if m.plan.secrets.Unlock != "identity" {
			return vault.VaultUnlock{}, vault.ErrCredential
		}
		return m.recipient(vault.EntryID(target))
	}
	if m.plan.secrets.Unlock != "passphrase" {
		return vault.VaultUnlock{}, vault.ErrCredential
	}
	pass, err := secretinput.Read(ctx, "New vault passphrase: ", 4096)
	if err != nil {
		return vault.VaultUnlock{}, err
	}
	repeat, err := secretinput.Read(ctx, "Confirm new vault passphrase: ", 4096)
	defer clear(repeat)
	if err != nil || !bytes.Equal(pass, repeat) {
		clear(pass)
		if err != nil {
			return vault.VaultUnlock{}, err
		}
		return vault.VaultUnlock{}, vault.ErrCredential
	}
	return vault.VaultUnlock{Passphrase: pass}, nil
}

func (m *vaultMaintenance) initialEntries(ctx context.Context) (map[vault.EntryID]vault.Entry, error) {
	in, err := m.readPublic()
	if err != nil {
		return nil, err
	}
	collected := &vaultInitialSecrets{ctx: ctx, entries: make(map[vault.EntryID]vault.Entry)}
	if _, err := m.plan.preflightSnapshot(in, collected); err != nil {
		clearVaultEntries(collected.entries)
		return nil, err
	}
	return collected.entries, nil
}

type vaultInitialSecrets struct {
	ctx     context.Context
	entries map[vault.EntryID]vault.Entry
}

func (s *vaultInitialSecrets) Resolve(ref vault.Ref) ([]byte, error) {
	entry, present := s.entries[ref.ID]
	if present {
		if entry.Type != ref.Type {
			return nil, vault.ErrEntryType
		}
	} else {
		value, err := readVaultValue(s.ctx, ref)
		if err != nil {
			return nil, err
		}
		entry = vault.Entry{Type: ref.Type, Value: value}
		s.entries[ref.ID] = entry
	}
	return bytes.Clone(entry.Value), nil
}

func clearVaultEntries(entries map[vault.EntryID]vault.Entry) {
	for _, entry := range entries {
		clear(entry.Value)
	}
}

func readVaultValue(ctx context.Context, ref vault.Ref) ([]byte, error) {
	encoded, err := secretinput.Read(ctx, fmt.Sprintf("Base64 value for %s (%s): ", ref.ID, ref.Type), base64.StdEncoding.EncodedLen(maxVaultValueBytes))
	if err != nil {
		return nil, err
	}
	decoded, err := base64.StdEncoding.Strict().Decode(encoded, encoded)
	if err != nil || decoded == 0 || decoded > maxVaultValueBytes {
		clear(encoded)
		return nil, vault.ErrCredential
	}
	clear(encoded[decoded:])
	return encoded[:decoded], nil
}
