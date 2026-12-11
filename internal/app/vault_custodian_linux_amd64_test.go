package app

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestVaultCustodyListenerPreservesExistingPath(t *testing.T) {
	dir := t.TempDir()
	parent, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = parent.Close() }()
	const name = "custody.sock"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("owned by installer"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := listenVaultCustody(t.Context(), parent, name, func(*net.UnixConn) {}); err == nil {
		t.Fatal("bound over existing path")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "owned by installer" {
		t.Fatalf("existing path changed: %q, %v", data, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := listenVaultCustody(ctx, parent, "new.sock", func(*net.UnixConn) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "new.sock")); !os.IsNotExist(err) {
		t.Fatalf("socket path not removed on cancellation: %v", err)
	}
}
