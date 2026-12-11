package vault

import (
	"errors"
	"io"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	maxLinuxSelector = 1024
	maxLinuxDepth    = 64
	maxMountInfo     = 1 << 20
	linuxStatFields  = unix.STATX_TYPE | unix.STATX_MODE | unix.STATX_NLINK | unix.STATX_UID | unix.STATX_GID | unix.STATX_INO | unix.STATX_MNT_ID
	linuxConfined    = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV
)

var ErrLinuxCustody = errors.New("cannot verify Linux local vault custody")

// LinuxVaultMount identifies the mount the trusted supervisor attested. The
// metadata cannot establish that a block device's backing is actually local.
type LinuxVaultMount struct {
	ID           uint64
	Major, Minor uint32
}

// LinuxVaultAnchors are borrowed capabilities held open for the entire call.
// The supervisor must select an installed whole local ext4 volume without ID
// mapping and create detached procfs in the daemon's active PID namespace.
// Neither descriptor nor its attestation comes from a manifest or environment.
type LinuxVaultAnchors struct {
	MountRootFD int
	ProcRootFD  int
	Mount       LinuxVaultMount

	// A per-call fixture barrier after checking both pinned leaves.
	beforeReopen func()
}

// LinuxCustody identifies two owners and the distinct, unprivileged daemon
// account. The deployment owns exclusive membership of the daemon group and
// qualification of ACL visibility for the actual security policy.
type LinuxCustody struct {
	ProvisionerUID uint32
	CustodianUID   uint32
	DaemonUID      uint32
	DaemonGID      uint32
}

// ReadLinuxLocalX25519 reads an immutable pair under two distinct custody
// directories on a supervisor-attested ext4 mount. It never opens the ambient
// /proc pathname or follows mounts/links in credential selectors.
func ReadLinuxLocalX25519(anchors LinuxVaultAnchors, bundle, identity string, custody LinuxCustody, expected Binding) (*Snapshot, error) {
	bundleParts := linuxSelector(bundle)
	identityParts := linuxSelector(identity)
	if bundleParts == nil || identityParts == nil || !custody.valid() {
		return nil, ErrLinuxCustody
	}

	// The proc status describes this kernel thread, where credential-sensitive
	// opens and xattr queries must also run.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	proc, err := openLinuxProcSelf(anchors.ProcRootFD)
	if err != nil {
		return nil, err
	}
	defer closeLinuxFD(proc)
	if !linuxDaemonCredentials(proc, custody) {
		return nil, ErrLinuxCustody
	}
	procFDs, err := openLinuxConfined(proc, "fd", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return nil, ErrLinuxCustody
	}
	defer closeLinuxFD(procFDs)
	if !linuxVaultMountValid(anchors, proc, procFDs) {
		return nil, ErrLinuxCustody
	}

	cipher, err := pinLinuxVaultLeaf(anchors, procFDs, bundleParts, custody.ProvisionerUID, custody.DaemonGID)
	if err != nil {
		return nil, err
	}
	defer closeLinuxFD(cipher.fd)
	key, err := pinLinuxVaultLeaf(anchors, procFDs, identityParts, custody.CustodianUID, custody.DaemonGID)
	if err != nil {
		return nil, err
	}
	defer closeLinuxFD(key.fd)
	// With no links or mount crossings, distinct immediate directory inodes
	// cannot share descendants. This also catches case-folded aliases.
	if cipher.custodyRoot == key.custodyRoot {
		return nil, ErrLinuxCustody
	}
	if anchors.beforeReopen != nil {
		anchors.beforeReopen()
	}
	cipherFile, err := reopenLinuxLeaf(procFDs, cipher)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cipherFile.Close() }()
	keyFile, err := reopenLinuxLeaf(procFDs, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = keyFile.Close() }()
	return ReadX25519(cipherFile, keyFile, expected)
}

func (c LinuxCustody) valid() bool {
	return c.DaemonUID != 0 && c.DaemonGID != 0 && c.DaemonUID != c.ProvisionerUID &&
		c.DaemonUID != c.CustodianUID && c.ProvisionerUID != c.CustodianUID
}

func linuxSelector(path string) []string {
	if len(path) > maxLinuxSelector || strings.ContainsRune(path, '\\') {
		return nil
	}
	parts := strings.Split(path, "/")
	if len(parts) < 2 || len(parts) > maxLinuxDepth {
		return nil
	}
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || strings.IndexFunc(part, func(c rune) bool { return c < ' ' || c == 127 }) >= 0 {
			return nil
		}
	}
	return parts
}

func openLinuxProcSelf(procRoot int) (int, error) {
	var fs unix.Statfs_t
	var link [32]byte
	pid := strconv.Itoa(os.Getpid())
	// procRoot came from the supervisor, never by following an ambient mount.
	if unix.Fstatfs(procRoot, &fs) != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return -1, ErrLinuxCustody
	}
	n, err := unix.Readlinkat(procRoot, "self", link[:])
	if err != nil || string(link[:n]) != pid {
		return -1, ErrLinuxCustody
	}
	fd, err := openLinuxConfined(procRoot, pid, unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return -1, ErrLinuxCustody
	}
	return fd, nil
}

func openLinuxConfined(parent int, name string, flags uint64) (int, error) {
	return unix.Openat2(parent, name, &unix.OpenHow{Flags: flags | unix.O_CLOEXEC, Resolve: linuxConfined})
}

func closeLinuxFD(fd int) {
	// Read-only cleanup, not a publication or persistence barrier.
	_ = unix.Close(fd)
}

func readLinuxProcFile(parent int, name string, limit int) (string, error) {
	fd, err := openLinuxConfined(parent, name, unix.O_RDONLY|unix.O_NONBLOCK)
	if err != nil {
		return "", ErrLinuxCustody
	}
	file := os.NewFile(uintptr(fd), "vault proc metadata")
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil || len(data) > limit {
		return "", ErrLinuxCustody
	}
	return string(data), nil
}

func linuxDaemonCredentials(proc int, custody LinuxCustody) bool {
	tasks, err := openLinuxConfined(proc, "task", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return false
	}
	defer closeLinuxFD(tasks)
	thread, err := openLinuxConfined(tasks, strconv.Itoa(unix.Gettid()), unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return false
	}
	defer closeLinuxFD(thread)
	status, err := readLinuxProcFile(thread, "status", 16<<10)
	return err == nil && matchesLinuxDaemonStatus(status, custody)
}

func matchesLinuxDaemonStatus(status string, custody LinuxCustody) bool {
	uid, gid := strconv.FormatUint(uint64(custody.DaemonUID), 10), strconv.FormatUint(uint64(custody.DaemonGID), 10)
	seen := make(map[string]struct{}, 9)
	for line := range strings.SplitSeq(status, "\n") {
		key, value, _ := strings.Cut(line, ":")
		var valid bool
		switch key {
		case "Uid":
			valid = matchesLinuxIDs(value, uid)
		case "Gid":
			valid = matchesLinuxIDs(value, gid)
		case "Groups":
			groups := strings.Fields(value)
			valid = len(groups) == 0 || (len(groups) == 1 && groups[0] == gid)
		case "CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb":
			mask := strings.TrimSpace(value)
			valid = mask != "" && strings.Trim(mask, "0") == ""
		case "NoNewPrivs":
			valid = strings.TrimSpace(value) == "1"
		default:
			continue
		}
		if _, duplicate := seen[key]; duplicate || !valid {
			return false
		}
		seen[key] = struct{}{}
	}
	return len(seen) == 9
}

func matchesLinuxIDs(value, id string) bool {
	ids := strings.Fields(value)
	return len(ids) == 4 && ids[0] == id && ids[1] == id && ids[2] == id && ids[3] == id
}

func linuxVaultMountValid(anchors LinuxVaultAnchors, proc, procFDs int) bool {
	flags, err := unix.FcntlInt(uintptr(anchors.MountRootFD), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_PATH == 0 {
		return false
	}
	// ext4 inode 2 is the filesystem root. A subdirectory has the same mount
	// ID and device, so those alone are not enough to verify this anchor.
	const ext4RootInode = 2
	stat, err := statLinuxFD(anchors.MountRootFD)
	if err != nil || !anchors.Mount.matches(stat) || stat.Ino != ext4RootInode || stat.Uid != 0 ||
		stat.Mode&unix.S_IFMT != unix.S_IFDIR || stat.Mode&0022 != 0 {
		return false
	}
	info, err := readLinuxProcFile(proc, "mountinfo", maxMountInfo)
	return err == nil && matchesLinuxMountInfo(info, anchors.Mount) && linuxACLAbsent(procFDs, anchors.MountRootFD, true)
}

func (m LinuxVaultMount) matches(stat unix.Statx_t) bool {
	return m.ID != 0 && m.ID == stat.Mnt_id && m.Major == stat.Dev_major && m.Minor == stat.Dev_minor
}

func matchesLinuxMountInfo(info string, mount LinuxVaultMount) bool {
	prefix := strconv.FormatUint(mount.ID, 10) + " "
	device := strconv.FormatUint(uint64(mount.Major), 10) + ":" + strconv.FormatUint(uint64(mount.Minor), 10)
	found := false
	for line := range strings.SplitSeq(info, "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		fields := strings.Fields(line)
		if found || len(fields) < 10 || fields[2] != device || fields[3] != "/" {
			return false
		}
		separator := slices.Index(fields[6:], "-")
		if separator < 0 || len(fields) != 10+separator || fields[7+separator] != "ext4" {
			return false
		}
		found = true
	}
	return found
}

func statLinuxFD(fd int) (unix.Statx_t, error) {
	var st unix.Statx_t
	if unix.Statx(fd, "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, linuxStatFields, &st) != nil || st.Mask&linuxStatFields != linuxStatFields {
		return st, ErrLinuxCustody
	}
	return st, nil
}

func linuxACLAbsent(procFDs, fd int, directory bool) bool {
	return linuxACLErrno(procFDs, fd, "system.posix_acl_access") == unix.ENODATA &&
		(!directory || linuxACLErrno(procFDs, fd, "system.posix_acl_default") == unix.ENODATA)
}

func linuxACLErrno(procFDs, fd int, name string) unix.Errno {
	// Linux 6.13+: struct xattr_args with value/size zero requests the size.
	// AT_EMPTY_PATH selects an fdget path that rejects O_PATH. Resolve only
	// the live FD's kernel magic link under the trusted procfs fd directory.
	var numeric [24]byte
	path := append(strconv.AppendInt(numeric[:0], int64(fd), 10), 0)
	attr, err := unix.BytePtrFromString(name)
	if err != nil {
		return unix.EINVAL
	}
	var args struct {
		value uint64
		size  uint32
		flags uint32
	}
	_, _, errno := unix.Syscall6(unix.SYS_GETXATTRAT, uintptr(procFDs), uintptr(unsafe.Pointer(&path[0])), 0, uintptr(unsafe.Pointer(attr)), uintptr(unsafe.Pointer(&args)), unsafe.Sizeof(args))
	return errno
}

type linuxPinnedLeaf struct {
	fd          int
	stat        unix.Statx_t
	custodyRoot uint64
}

func pinLinuxVaultLeaf(anchors LinuxVaultAnchors, procFDs int, parts []string, uid, gid uint32) (linuxPinnedLeaf, error) {
	var leaf linuxPinnedLeaf
	parent := anchors.MountRootFD
	for i, part := range parts {
		directory := i < len(parts)-1
		flags := uint64(unix.O_PATH)
		if directory {
			flags |= unix.O_DIRECTORY
		}
		child, err := openLinuxConfined(parent, part, flags)
		if err != nil {
			return linuxPinnedLeaf{}, ErrLinuxCustody
		}
		st, err := statLinuxFD(child)
		if err != nil || !anchors.Mount.matches(st) || !ownedLinuxInput(st, uid, gid, directory) || !linuxACLAbsent(procFDs, child, directory) {
			closeLinuxFD(child)
			return linuxPinnedLeaf{}, ErrLinuxCustody
		}
		if !directory {
			leaf.fd, leaf.stat = child, st
			return leaf, nil
		}
		if i == 0 {
			leaf.custodyRoot = st.Ino
		}
		defer closeLinuxFD(child)
		parent = child
	}
	return linuxPinnedLeaf{}, ErrLinuxCustody
}

func ownedLinuxInput(st unix.Statx_t, uid, gid uint32, directory bool) bool {
	if st.Uid != uid || st.Gid != gid {
		return false
	}
	if directory {
		return st.Mode&^0750 == unix.S_IFDIR
	}
	return st.Mode&^0640 == unix.S_IFREG && st.Nlink == 1
}

func reopenLinuxLeaf(procFDs int, leaf linuxPinnedLeaf) (*os.File, error) {
	// Only this numeric entry in the trusted procfs fd directory may follow a
	// magic link. The original O_PATH descriptor stays open across the check.
	fd, err := unix.Openat(procFDs, strconv.Itoa(leaf.fd), unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, ErrLinuxCustody
	}
	st, err := statLinuxFD(fd)
	if err != nil || !sameLinuxLeaf(leaf.stat, st) {
		closeLinuxFD(fd)
		return nil, ErrLinuxCustody
	}
	return os.NewFile(uintptr(fd), "vault input"), nil
}

func sameLinuxLeaf(before, after unix.Statx_t) bool {
	return before.Mnt_id == after.Mnt_id && before.Dev_major == after.Dev_major && before.Dev_minor == after.Dev_minor &&
		before.Ino == after.Ino && before.Mode == after.Mode && before.Uid == after.Uid && before.Gid == after.Gid &&
		before.Nlink == 1 && after.Nlink == 1
}
