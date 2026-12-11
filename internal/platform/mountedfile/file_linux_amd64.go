package mountedfile

import (
	"errors"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

var ErrCustody = errors.New("cannot verify mounted file custody")

// Slot comes from the trusted launcher or a static profile, not the manifest.
// Parent is an absolute directory on the process root mount. UID and GID
// identify the service account; the selected file must be owned by root:GID.
type Slot struct {
	Parent string
	Name   string
	UID    uint32
	GID    uint32
}

// Open proves local custody at a literal slot in the managed Linux profile.
// The trusted runtime freezes the mount layout and starts the service as PID 1
// without privilege, in its own PID and mount namespaces. The launcher, not
// Open, authenticates enrollment and protects the backing inode from writers.
// The caller owns the returned read-only file.
func Open(slot Slot, literal string) (*os.File, error) {
	if !slot.matches(literal) || !slot.matchesAccount() || unix.Getpid() != 1 {
		return nil, ErrCustody
	}
	root, err := unix.Open("/", unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, ErrCustody
	}
	defer closeFD(root)
	parent, err := pinParent(root, slot.Parent)
	if err != nil {
		return nil, ErrCustody
	}
	defer closeFD(parent)
	leaf, err := openUnder(parent, slot.Name, unix.O_PATH, false)
	if err != nil {
		return nil, ErrCustody
	}
	defer closeFD(leaf)
	var st unix.Stat_t
	if unix.Fstat(leaf, &st) != nil || st.Mode != unix.S_IFREG|0440 || st.Uid != 0 || st.Gid != slot.GID || st.Nlink != 1 {
		return nil, ErrCustody
	}

	proc, err := openUnder(root, "proc", unix.O_PATH|unix.O_DIRECTORY, false)
	if err != nil {
		return nil, ErrCustody
	}
	defer closeFD(proc)
	var procFS unix.Statfs_t
	var self [2]byte
	n, err := unix.Readlinkat(proc, "self", self[:])
	if err != nil || n != 1 || self[0] != '1' || unix.Fstatfs(proc, &procFS) != nil || procFS.Type != unix.PROC_SUPER_MAGIC {
		return nil, ErrCustody
	}
	own, err := openUnder(proc, "1", unix.O_PATH|unix.O_DIRECTORY, true)
	if err != nil {
		return nil, ErrCustody
	}
	defer closeFD(own)
	fdinfo, err := openUnder(own, "fdinfo", unix.O_PATH|unix.O_DIRECTORY, true)
	if err != nil {
		return nil, ErrCustody
	}
	defer closeFD(fdinfo)
	fds, err := openUnder(own, "fd", unix.O_PATH|unix.O_DIRECTORY, true)
	if err != nil {
		return nil, ErrCustody
	}
	defer closeFD(fds)
	info, err := openProcFile(own, "mountinfo")
	if err != nil {
		return nil, ErrCustody
	}
	defer func() { _ = info.Close() }()

	var procStat unix.Stat_t
	if unix.Fstat(proc, &procStat) != nil {
		return nil, ErrCustody
	}
	rootMount := mountID(fdinfo, root)
	procMount := mountID(fdinfo, proc)
	leafMount := mountID(fdinfo, leaf)
	if rootMount == "" || procMount == "" || leafMount == "" || rootMount == procMount || rootMount == leafMount || procMount == leafMount || mountID(fdinfo, parent) != rootMount {
		return nil, ErrCustody
	}
	if !matchesMounts(info, rootMount, newMount(procMount, "/proc", procStat.Dev), newMount(leafMount, literal, st.Dev)) {
		return nil, ErrCustody
	}
	return reopenLeaf(fds, fdinfo, leaf, st, leafMount)
}

func (s Slot) matches(literal string) bool {
	if s.UID == 0 || s.GID == 0 || !validComponent(s.Name) {
		return false
	}
	if !strings.HasPrefix(s.Parent, "/") || literal != s.Parent+"/"+s.Name {
		return false
	}
	for part := range strings.SplitSeq(s.Parent[1:], "/") {
		if !validComponent(part) {
			return false
		}
	}
	return true
}

func validComponent(part string) bool {
	if part == "" || part == "." || part == ".." {
		return false
	}
	for i := range len(part) {
		c := part[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '.', c == '-':
		default:
			return false
		}
	}
	return true
}

func (s Slot) matchesAccount() bool {
	uid, gid := int(s.UID), int(s.GID)
	ruid, euid, suid := unix.Getresuid()
	rgid, egid, sgid := unix.Getresgid()
	if ruid != uid || euid != uid || suid != uid || rgid != gid || egid != gid || sgid != gid {
		return false
	}
	groups, err := unix.Getgroups()
	if err != nil {
		return false
	}
	for _, group := range groups {
		if group != gid {
			return false
		}
	}
	return true
}

func openUnder(parent int, path string, flags uint64, sameMount bool) (int, error) {
	resolve := uint64(unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS)
	if sameMount {
		resolve |= unix.RESOLVE_NO_XDEV
	}
	return unix.Openat2(parent, path, &unix.OpenHow{Flags: flags | unix.O_CLOEXEC, Resolve: resolve})
}

func closeFD(fd int) {
	_ = unix.Close(fd)
}

func pinParent(root int, absolute string) (int, error) {
	var st unix.Stat_t
	if unix.Fstat(root, &st) != nil || st.Uid != 0 || st.Mode&022 != 0 {
		return -1, ErrCustody
	}
	current := root
	for part := range strings.SplitSeq(absolute[1:], "/") {
		next, err := openUnder(current, part, unix.O_PATH|unix.O_DIRECTORY, true)
		if current != root {
			_ = unix.Close(current)
		}
		if err != nil {
			return -1, ErrCustody
		}
		if unix.Fstat(next, &st) != nil || st.Uid != 0 || st.Mode&022 != 0 {
			_ = unix.Close(next)
			return -1, ErrCustody
		}
		current = next
	}
	return current, nil
}

func openProcFile(parent int, name string) (*os.File, error) {
	fd, err := openUnder(parent, name, unix.O_RDONLY, true)
	if err != nil {
		return nil, ErrCustody
	}
	return os.NewFile(uintptr(fd), "mounted file metadata"), nil
}

func reopenLeaf(fds, fdinfo, leaf int, pinned unix.Stat_t, expectedMount string) (*os.File, error) {
	// Only the numeric link to the live O_PATH pin is allowed to redirect.
	fd, err := unix.Openat(fds, strconv.Itoa(leaf), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, ErrCustody
	}
	var actual unix.Stat_t
	if unix.Fstat(fd, &actual) != nil || actual.Dev != pinned.Dev || actual.Ino != pinned.Ino || actual.Mode != pinned.Mode || actual.Uid != pinned.Uid || actual.Gid != pinned.Gid || actual.Nlink != pinned.Nlink || mountID(fdinfo, fd) != expectedMount {
		_ = unix.Close(fd)
		return nil, ErrCustody
	}
	if _, err := unix.Fgetxattr(fd, "system.posix_acl_access", nil); err != unix.ENODATA {
		_ = unix.Close(fd)
		return nil, ErrCustody
	}
	return os.NewFile(uintptr(fd), "mounted input"), nil
}
