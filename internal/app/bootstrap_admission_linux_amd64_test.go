package app

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLinuxLaunchRecordAdmission(t *testing.T) {
	const label = "/approved/deployment.json"
	const id = "11223344556677889900aabbccddeeff"
	input := func(path, data string) linuxLaunchInput {
		digest := sha256.Sum256([]byte(data))
		return linuxLaunchInput{Path: path, Pin: hex.EncodeToString(digest[:]), Data: []byte(data)}
	}
	for _, tc := range []struct {
		name   string
		change func(*linuxLaunchRecord)
	}{
		{name: "selected control"},
		{"aliases cannot be cleaned", func(r *linuxLaunchRecord) { r.Bundle = "bundle/../bundle/selected.age" }},
		{"absolute vault selector", func(r *linuxLaunchRecord) { r.Identity = "/key/identity" }},
		{"deep vault selector", func(r *linuxLaunchRecord) { r.Bundle = strings.Repeat("part/", 64) + "leaf" }},
		{"duplicate roles", func(r *linuxLaunchRecord) { r.Roles = []string{"access", "access"} }},
		{"unknown role", func(r *linuxLaunchRecord) { r.Roles = []string{"access", "execution"} }},
		{"missing pin", func(r *linuxLaunchRecord) { r.IdentityPin = "" }},
		{"unselected path label", func(r *linuxLaunchRecord) { r.ManifestPath = "/other/deployment.json" }},
		{"valid substitute public bytes", func(r *linuxLaunchRecord) {
			cert := r.Public[bootstrapPublicListener]
			cert.Data = []byte("different synthetic certificate")
			r.Public[bootstrapPublicListener] = cert
		}},
		{"oversized public bytes", func(r *linuxLaunchRecord) {
			r.Public[bootstrapPublicListener] = input("listener.pem", strings.Repeat("x", maxCertificateBytes+1))
		}},
		{"unknown public slot", func(r *linuxLaunchRecord) { r.Public["database.ca"] = input("db.pem", "not a slot") }},
		{"non-detached profile", func(r *linuxLaunchRecord) { r.DetachedProc = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := linuxLaunchRecord{
				ManifestPath: label, Manifest: input(label, `{"scope_id":"site"}`),
				Public: map[string]linuxLaunchInput{bootstrapPublicListener: input("listener.pem", "synthetic certificate")},
				Epoch:  id, Deployment: id, Location: id, Revision: id, Generation: 2, Scope: "site", Roles: []string{"access", "inbox"},
				Bundle: "bundle/selected.age", Identity: "key/identity", CiphertextPin: strings.Repeat("a", 64), IdentityPin: strings.Repeat("b", 64),
				Custody: linuxLaunchCustody{Provisioner: 501, Custodian: 502, Daemon: 503, Group: 504},
				Self:    linuxLaunchPID{PID: 101, Device: 7, Inode: 1}, Parent: linuxLaunchPID{PID: 100, Device: 7, Inode: 2},
				Owner: linuxLaunchPID{PID: 102, Device: 7, Inode: 3}, Proc: linuxLaunchAnchor{MountID: 10, LegacyID: 11, Inode: 1},
				Ext4: linuxLaunchAnchor{MountID: 20, LegacyID: 21, Inode: 2}, LocalExt4: true, DetachedProc: true,
			}
			if tc.change != nil {
				tc.change(&r)
			}
			data, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodeLinuxLaunchRecord(data, label)
			if tc.change == nil {
				if err != nil || got.Generation != 2 || string(got.Public[bootstrapPublicListener].Data) != "synthetic certificate" {
					t.Fatalf("selected launch input was not admitted: %v", err)
				}
				duplicate := append([]byte(`{"epoch":"wrong",`), data[1:]...)
				if _, err := decodeLinuxLaunchRecord(duplicate, label); !errors.Is(err, errBootstrapCustody) {
					t.Fatal("ambiguous authority field was accepted")
				}
			} else if !errors.Is(err, errBootstrapCustody) {
				t.Fatalf("invalid launch input did not fail closed: %v", err)
			}
		})
	}
}

func TestLinuxLaunchRejectsDescriptorAliases(t *testing.T) {
	var hdr [linuxLaunchHeaderSize]byte
	copy(hdr[:], linuxLaunchMagic)
	for _, fds := range [][2]uint32{{4, 4}, {2, 6}, {5, 0}, {9, 6}, {4, 9}, {1 << 31, 6}} {
		binary.LittleEndian.PutUint32(hdr[len(linuxLaunchMagic):], fds[0])
		binary.LittleEndian.PutUint32(hdr[len(linuxLaunchMagic)+4:], fds[1])
		if _, _, ok := linuxLaunchFDs(hdr[:], 9); ok {
			t.Errorf("accepted non-anchor descriptor pair %v", fds)
		}
	}
}

func TestLinuxLaunchRejectsUntrustedControlFD(t *testing.T) {
	path := t.TempDir() + "/regular"
	if err := os.WriteFile(path, []byte(linuxLaunchMagic+"malformed capsule"), 0400); err != nil {
		t.Fatal(err)
	}
	regular, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readLinuxLaunchAdmission(regular, path); !errors.Is(err, errBootstrapCustody) {
		t.Fatalf("ordinary file became an authority: %v", err)
	}
	if _, err := unix.FcntlInt(uintptr(regular), unix.F_GETFD, 0); err != unix.EBADF {
		t.Fatal("refused control descriptor remained open")
	}
	unsealed, err := unix.MemfdCreate("unsealed-test", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readLinuxLaunchAdmission(unsealed, path); !errors.Is(err, errBootstrapCustody) {
		t.Fatalf("unsealed memfd became an authority: %v", err)
	}
}

func TestLinuxLaunchRejectsForeignPIDFSObject(t *testing.T) {
	fd, err := unix.PidfdOpen(unix.Getpid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		t.Fatal(err)
	}
	self := linuxLaunchPID{PID: int32(unix.Getpid()), Device: st.Dev, Inode: st.Ino}
	got, ok := self.open()
	if !ok {
		t.Fatal("live matching process was rejected")
	}
	_ = unix.Close(got)
	self.Inode ^= 1
	if got, ok := self.open(); ok {
		_ = unix.Close(got)
		t.Fatal("same numeric PID substituted for a foreign pidfs object")
	}
	if linuxLaunchStatus([]byte("Pid:\t40\nNSpid:\t40 40\n"), "40") ||
		!linuxLaunchStatus([]byte("Pid:\t40\nNSpid:\t40\n"), "40") {
		t.Fatal("PID namespace status does not distinguish coincident numeric PIDs")
	}
}
