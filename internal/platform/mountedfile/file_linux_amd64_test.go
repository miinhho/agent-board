package mountedfile

import (
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLiteralSlotRefusesEquivalentLocators(t *testing.T) {
	const literal = "/etc/agent-board/input/vault.json"
	slot := Slot{Parent: "/etc/agent-board/input", Name: "vault.json", UID: 1000, GID: 1000}
	if !slot.matches(literal) {
		t.Fatal("rejected the literal slot")
	}
	for _, alias := range []string{
		"etc/agent-board/input/vault.json",
		"/etc//agent-board/input/vault.json",
		"/etc/agent-board/./input/vault.json",
		"/etc/agent-board/state/../input/vault.json",
		"/etc/agent-board/input/other.json",
		literal + "/",
		literal + "\x00",
	} {
		if slot.matches(alias) {
			t.Errorf("accepted alias %q", alias)
		}
	}
	slot.Parent = "/etc/agent-board/state/../input"
	if slot.matches(slot.Parent + "/vault.json") {
		t.Fatal("accepted traversal in the trusted specification")
	}
}

func TestMountEvidenceUsesHeldIDsAndPerMountOptions(t *testing.T) {
	const (
		root = "20 1 0:42 / / rw - overlay overlay rw\n"
		proc = "31 20 0:68 / /proc rw,nosuid,nodev,noexec - proc proc rw\n"
		leaf = "40 20 8:2 /rev/vault.json /etc/agent-board/input/vault.json ro,nosuid - ext4 /dev/sda2 rw\n"
	)
	procPin := mount{id: "31", point: "/proc", device: "0:68"}
	leafPin := mount{id: "40", point: "/etc/agent-board/input/vault.json", device: "8:2"}
	if !matchesMounts(strings.NewReader(root+proc+leaf), "20", procPin, leafPin) {
		t.Fatal("rejected a private read-only bind on a writable superblock")
	}
	t.Run("nonbreaking space in backing path", func(t *testing.T) {
		unicodeLeaf := strings.Replace(leaf, "/rev/vault.json", "/rev\u00a0one/vault.json", 1)
		if !matchesMounts(strings.NewReader(root+proc+unicodeLeaf), "20", procPin, leafPin) {
			t.Fatal("rejected a valid bind with a nonbreaking space in its backing path")
		}
	})
	for _, tc := range []struct{ name, info string }{
		{"no proc", root + leaf},
		{"foreign proc root", root + strings.Replace(proc, " / /proc", " /1 /proc", 1) + leaf},
		{"non proc", root + strings.Replace(proc, "- proc", "- tmpfs", 1) + leaf},
		{"reused proc ID", root + proc + strings.Replace(proc, "/proc", "/proc-again", 1) + leaf},
		{"no file mount", root + proc},
		{"wrong ID", root + proc + strings.Replace(leaf, "40 20", "41 20", 1)},
		{"wrong parent", root + proc + strings.Replace(leaf, "40 20", "40 39", 1)},
		{"wrong device", root + proc + strings.Replace(leaf, "8:2", "8:3", 1)},
		{"stale mount ID", root + proc + strings.Replace(leaf, "/input/", "/unrelated/", 1)},
		{"only superblock ro", root + proc + strings.ReplaceAll(strings.Replace(leaf, "ro,nosuid", "rw,nosuid", 1), "/dev/sda2 rw", "/dev/sda2 ro")},
		{"shared", root + proc + strings.Replace(leaf, " - ", " shared:5 - ", 1)},
		{"slave", root + proc + strings.Replace(leaf, " - ", " master:5 - ", 1)},
		{"propagation source", root + proc + strings.Replace(leaf, " - ", " propagate_from:5 - ", 1)},
		{"unbindable", root + proc + strings.Replace(leaf, " - ", " unbindable - ", 1)},
		{"stacked leaf", root + proc + leaf + strings.Replace(leaf, "40 20", "41 40", 1)},
		{"duplicate leaf ID", root + proc + leaf + strings.Replace(leaf, "/input/", "/unrelated/", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if matchesMounts(strings.NewReader(tc.info), "20", procPin, leafPin) {
				t.Fatal("accepted inconsistent mount evidence")
			}
		})
	}
}

// These two tests exercise the real Linux proc and ACL operations, not launch
// admission. The ordinary test process is not the isolated service PID 1.
func TestHeldFileDoesNotReopenExchangedPath(t *testing.T) {
	fds, fdinfo := ownTestProcFDs(t)
	path := filepath.Join(t.TempDir(), "mounted.json")
	if err := os.WriteFile(path, []byte("held generation"), 0440); err != nil {
		t.Fatal(err)
	}
	leaf, st := testPin(t, path)
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("replacement generation"), 0440); err != nil {
		t.Fatal(err)
	}
	id := mountID(fdinfo, leaf)
	if id == "" {
		t.Fatal("missing held file mount ID")
	}
	f, err := reopenLeaf(fds, fdinfo, leaf, st, id)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if b, err := io.ReadAll(f); err != nil || string(b) != "held generation" {
		t.Fatalf("reopened the wrong file: %q (%v)", b, err)
	}
	if wrong, err := reopenLeaf(fds, fdinfo, leaf, st, "0"); !errors.Is(err, ErrCustody) {
		if wrong != nil {
			_ = wrong.Close()
		}
		t.Fatal("accepted an FD from an unexpected mount")
	}
}

func TestHeldFileRejectsACLWithUnchangedMode(t *testing.T) {
	fds, fdinfo := ownTestProcFDs(t)
	path := filepath.Join(t.TempDir(), "mounted.json")
	if err := os.WriteFile(path, []byte("bytes readable by an extra UID"), 0440); err != nil {
		t.Fatal(err)
	}
	// Linux POSIX ACL version 2: owner read, named user read, group read,
	// mask read, and no access for other. The resulting mode remains 0440.
	acl := binary.LittleEndian.AppendUint32(nil, 2)
	for _, entry := range []struct {
		tag, perm uint16
		id        uint32
	}{{1, 4, ^uint32(0)}, {2, 4, uint32(os.Getuid()) + 1}, {4, 4, ^uint32(0)}, {16, 4, ^uint32(0)}, {32, 0, ^uint32(0)}} {
		acl = binary.LittleEndian.AppendUint16(acl, entry.tag)
		acl = binary.LittleEndian.AppendUint16(acl, entry.perm)
		acl = binary.LittleEndian.AppendUint32(acl, entry.id)
	}
	if err := unix.Setxattr(path, "system.posix_acl_access", acl, 0); err != nil {
		if errors.Is(err, unix.ENOTSUP) {
			t.Skip("test filesystem cannot store a POSIX access ACL")
		}
		t.Fatal(err)
	}
	leaf, st := testPin(t, path)
	if st.Mode&0777 != 0440 {
		t.Fatalf("test ACL changed the mode: %o", st.Mode&0777)
	}
	id := mountID(fdinfo, leaf)
	if id == "" {
		t.Fatal("missing held ACL file mount ID")
	}
	if f, err := reopenLeaf(fds, fdinfo, leaf, st, id); !errors.Is(err, ErrCustody) {
		if f != nil {
			_ = f.Close()
		}
		t.Fatal("accepted a file with an effective named-user access ACL")
	}
}

func ownTestProcFDs(t *testing.T) (fds, fdinfo int) {
	t.Helper()
	own := "/proc/" + strconv.Itoa(os.Getpid()) + "/"
	open := func(path string) int {
		fd, err := unix.Open(path, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = unix.Close(fd) })
		return fd
	}
	return open(own + "fd"), open(own + "fdinfo")
}

func testPin(t *testing.T, path string) (int, unix.Stat_t) {
	t.Helper()
	fd, err := unix.Open(path, unix.O_PATH|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatal(err)
	}
	return fd, st
}
