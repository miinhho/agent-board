package vault

import (
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestLinuxSelectorsCannotEscapeCustodyDirectory(t *testing.T) {
	for _, path := range []string{"vault.age", "/bundle/vault.age", "bundle//vault.age", "bundle/../key", "bundle/./vault.age", "bundle/", `bundle/a\vault.age`, "bundle/\x00key", strings.Repeat("a/", maxLinuxDepth) + "leaf"} {
		if linuxSelector(path) != nil {
			t.Errorf("accepted ambiguous or unscoped selector %q", path)
		}
	}
	if parts := linuxSelector("custody/rotation/vault.age"); len(parts) != 3 || parts[0] != "custody" {
		t.Fatal("rejected nested selection within custody root")
	}
}

func TestLinuxMountInfoRequiresExactlyOneWholeExt4Mount(t *testing.T) {
	const good = "123 1 7:42 / /vault rw,nosuid shared:1 - ext4 /dev/loop42 rw\n"
	mount := LinuxVaultMount{ID: 123, Major: 7, Minor: 42}
	if !matchesLinuxMountInfo("1 0 0:2 / /proc rw - proc proc rw\n"+good, mount) {
		t.Fatal("did not recognize the selected whole ext4 mount")
	}
	for name, info := range map[string]string{
		"wrong device":    strings.Replace(good, "7:42", "7:41", 1),
		"wrong mount":     strings.Replace(good, "123", "124", 1),
		"subtree mount":   strings.Replace(good, " / /vault ", " /subtree /vault ", 1),
		"same device NFS": strings.Replace(good, " ext4 ", " nfs ", 1),
		"duplicate ID":    good + good,
		"missing fields":  "123 1 7:42 / /vault rw - ext4\n",
	} {
		if matchesLinuxMountInfo(info, mount) {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestLinuxDaemonCredentialsRejectFallbackPrivileges(t *testing.T) {
	const status = "Uid:\t1403\t1403\t1403\t1403\nGid:\t1409\t1409\t1409\t1409\nGroups:\t1409\nCapInh:\t0000\nCapPrm:\t0000\nCapEff:\t0000\nCapBnd:\t0000\nCapAmb:\t0000\nNoNewPrivs:\t1\n"
	custody := LinuxCustody{ProvisionerUID: 1401, CustodianUID: 1402, DaemonUID: 1403, DaemonGID: 1409}
	if !matchesLinuxDaemonStatus(status, custody) {
		t.Fatal("rejected separate daemon with dedicated group and no capabilities")
	}
	for name, observed := range map[string]string{
		"different fsuid": strings.Replace(status, "1403\n", "0\n", 1),
		"extra group":     strings.Replace(status, "Groups:\t1409", "Groups:\t1409 0", 1),
		"DAC override":    strings.Replace(status, "CapEff:\t0000", "CapEff:\t0002", 1),
		"ambient caps":    strings.Replace(status, "CapAmb:\t0000", "CapAmb:\t0002", 1),
		"can gain privs":  strings.Replace(status, "NoNewPrivs:\t1", "NoNewPrivs:\t0", 1),
		"missing field":   strings.Replace(status, "CapBnd:\t0000\n", "", 1),
		"duplicate field": status + "CapBnd:\t0000\n",
	} {
		if matchesLinuxDaemonStatus(observed, custody) {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestLinuxReadableLeafMustMatchThePinnedInode(t *testing.T) {
	before := unix.Statx_t{Ino: 7, Mnt_id: 8, Dev_major: 7, Dev_minor: 1, Mode: unix.S_IFREG | 0640, Uid: 42, Gid: 43, Nlink: 1}
	for _, change := range []func(*unix.Statx_t){
		func(after *unix.Statx_t) { after.Ino++ },
		func(after *unix.Statx_t) { after.Mnt_id++ },
		func(after *unix.Statx_t) { after.Dev_minor++ },
		func(after *unix.Statx_t) { after.Nlink = 0 },
		func(after *unix.Statx_t) { after.Nlink = 2 },
		func(after *unix.Statx_t) { after.Uid++ },
		func(after *unix.Statx_t) { after.Mode |= 0004 },
	} {
		after := before
		change(&after)
		if sameLinuxLeaf(before, after) {
			t.Errorf("accepted changed inode, ancestry, access or link count: %+v", after)
		}
	}
}
