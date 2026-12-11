package vault

import (
	"errors"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLinuxVaultReceiptSurvivesInterruptedAcknowledgement(t *testing.T) {
	w, custody, _ := writerFixture(t)
	unlock := writerKey(t, custody)
	location, original := writerInitial(t, w, unlock)
	path := t.TempDir()
	if err := os.Chmod(path, 0700); err != nil {
		t.Fatal(err)
	}
	receipts, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closeWriterHandle(receipts)
	if err := w.RetainIntent(original, receipts); err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(original, unlock); err != nil {
		t.Fatal(err)
	}
	staged, err := w.PrepareSet(location, original.Proposed, Ref{ID: writerEntryID, Type: DatabasePassword}, []byte("retained update"), unlock)
	if err != nil {
		t.Fatal(err)
	}
	w.control.profile.beforeSync = func(file *os.File) error {
		if file == receipts {
			return unix.EIO
		}
		return nil
	}
	if err := w.RetainIntent(staged, receipts); !errors.Is(err, ErrWriterStorage) {
		t.Fatalf("failed receipt barrier reported durable: %v", err)
	}
	if selected, err := w.ActiveRevision(location); err != nil || selected != original.Proposed {
		t.Fatalf("retaining an intent changed selection: %v", err)
	}
	w = restartWriterFixture(t, w)
	last, err := w.ReadRetainedIntent(original.Proposed.ID, receipts)
	if err != nil || last != original {
		t.Fatalf("last-good intent was lost: %v", err)
	}
	if err := w.RecoverAuthority(location, &last, unlock); err != nil {
		t.Fatal(err)
	}
	candidate, err := w.ReadRetainedIntent(staged.Proposed.ID, receipts)
	if err != nil || candidate != staged {
		t.Fatalf("prepared intent was lost: %v", err)
	}
	if err := w.RetainIntent(candidate, receipts); err != nil {
		t.Fatal(err)
	}
	if err := w.Activate(candidate, unlock); err != nil {
		t.Fatal(err)
	}
	checkWriterValues(t, w, location, staged.Proposed, unlock, "retained update")
}
