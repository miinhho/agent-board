package app

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

type linuxDirectoryPin struct {
	Path   string `json:"path"`
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

func (p linuxDirectoryPin) matchesDatabase(path string) bool {
	return p.Path == filepath.Dir(path) && p.Device != 0 && p.Inode != 0
}

// A supervisor-controlled parent prevents the unprivileged owner from
// replacing the enrolled directory itself. Its exclusive mode protects the
// main file and future sidecar opens for the lifetime of the SQLite pool.
func openLinuxPrivateDirectory(pin linuxDirectoryPin, owner uint32) (*os.File, error) {
	if pin.Device == 0 || pin.Inode == 0 || owner == 0 || !filepath.IsAbs(pin.Path) ||
		!validBootstrapFilePath(pin.Path) || strings.ContainsRune(pin.Path, '\\') {
		return nil, errBootstrapCustody
	}
	parent, err := openLinuxSupervisorPath(filepath.Dir(pin.Path), true, true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = parent.Close() }()
	fd, err := unix.Openat2(int(parent.Fd()), filepath.Base(pin.Path), &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: linuxSupervisorResolve,
	})
	if err != nil {
		return nil, errBootstrapCustody
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Dev != pin.Device || st.Ino != pin.Inode || st.Uid != owner ||
		st.Mode != unix.S_IFDIR|0700 || !linuxPrivateACLAbsent(fd) {
		_ = unix.Close(fd)
		return nil, errBootstrapCustody
	}
	return os.NewFile(uintptr(fd), "enrolled private directory"), nil
}

func linuxPrivateACLAbsent(fd int) bool {
	for _, name := range [...]string{"system.posix_acl_access", "system.posix_acl_default"} {
		if _, err := unix.Fgetxattr(fd, name, nil); err != unix.ENODATA && err != unix.ENOTSUP {
			return false
		}
	}
	return true
}

func openLinuxSQLiteNamespace(pin linuxDirectoryPin, owner uint32) (*os.File, error) {
	dir, err := openLinuxPrivateDirectory(pin, owner)
	if err != nil {
		return nil, err
	}
	fd := int(dir.Fd())
	if unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) != nil {
		_ = dir.Close()
		return nil, errBootstrapCustody
	}
	// SQLite opens its own files by name. Reject a foreign leaf rather
	// than allowing it to follow an alias, write through an unexpected
	// inode, or use sidecars left by a different service account.
	const maxSQLiteNamespaceFiles = 16
	names, err := dir.Readdirnames(maxSQLiteNamespaceFiles + 1)
	if err != nil && !errors.Is(err, io.EOF) || len(names) > maxSQLiteNamespaceFiles {
		_ = dir.Close()
		return nil, errBootstrapCustody
	}
	for _, name := range names {
		var st unix.Stat_t
		if unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW) != nil || st.Uid != owner ||
			st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Mode&0022 != 0 {
			_ = dir.Close()
			return nil, errBootstrapCustody
		}
	}
	return dir, nil
}
