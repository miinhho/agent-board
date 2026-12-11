//go:build windows || linux || darwin || dragonfly || freebsd || netbsd || openbsd

package sqlitestate

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSingleWriterAcrossReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	database := filepath.Join(dir, "access.sqlite")
	guard, err := Hold(database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = guard.Close() }()
	if other, err := Hold(filepath.Join(dir, "gateway.sqlite")); err == nil {
		_ = other.Close()
		t.Fatal("second writer acquired the live namespace")
	}
	stage := filepath.Join(dir, "schema-stage")
	if err := os.WriteFile(stage, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(stage, database); err != nil {
		t.Fatalf("guard prevented schema publication: %v", err)
	}
	if err := os.Remove(stage); err != nil {
		t.Fatal(err)
	}
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Hold(database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := restarted.Close(); err != nil {
			t.Error(err)
		}
	}()
	if b, err := os.ReadFile(database); err != nil || string(b) != "original" {
		t.Fatal("reacquiring a namespace damaged the existing database")
	}
}

func TestRejectAliasedSidecar(t *testing.T) {
	dir := t.TempDir()
	database := filepath.Join(dir, "private", "access.sqlite")
	guard, err := Hold(database)
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(dir, "unrelated")
	if err := os.WriteFile(other, []byte("unchanged"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(other, database+"-wal"); err != nil {
		t.Fatal(err)
	}
	if guard, err := Hold(database); err == nil {
		_ = guard.Close()
		t.Fatal("state admitted a WAL aliased to an unrelated file")
	}
}
