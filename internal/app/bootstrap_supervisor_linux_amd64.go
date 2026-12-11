package app

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

const linuxSupervisorResolve = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS

// openLinuxSupervisorPath walks held directories, rather than checking a
// pathname and reopening it. Enrollment selects the path and, when applicable,
// a particular mount; only the final explicitly selected anchor may cross one.
func openLinuxSupervisorPath(path string, directory, allowFinalMount bool) (*os.File, error) {
	if !filepath.IsAbs(path) || !validBootstrapFilePath(path) || strings.ContainsRune(path, '\\') {
		return nil, errBootstrapCustody
	}
	parts := strings.Split(path[1:], "/")
	fd, err := unix.Open("/", unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, errBootstrapCustody
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || !linuxSupervisorObject(st, true) {
		_ = unix.Close(fd)
		return nil, errBootstrapCustody
	}
	for i, part := range parts {
		final := i == len(parts)-1
		dir := !final || directory
		flags := uint64(unix.O_RDONLY | unix.O_NONBLOCK)
		if dir && !final {
			flags = unix.O_PATH | unix.O_DIRECTORY
		} else if dir {
			flags |= unix.O_DIRECTORY
		}
		resolve := uint64(linuxSupervisorResolve)
		if !final || !allowFinalMount {
			resolve |= unix.RESOLVE_NO_XDEV
		}
		next, err := unix.Openat2(fd, part, &unix.OpenHow{Flags: flags | unix.O_CLOEXEC, Resolve: resolve})
		_ = unix.Close(fd)
		if err != nil {
			return nil, errBootstrapCustody
		}
		fd = next
		if unix.Fstat(fd, &st) != nil || !linuxSupervisorObject(st, dir) {
			_ = unix.Close(fd)
			return nil, errBootstrapCustody
		}
	}
	return os.NewFile(uintptr(fd), "installed supervisor input"), nil
}

func linuxSupervisorObject(st unix.Stat_t, directory bool) bool {
	if st.Uid != 0 || st.Mode&0022 != 0 {
		return false
	}
	if directory {
		return st.Mode&unix.S_IFMT == unix.S_IFDIR
	}
	return st.Mode&unix.S_IFMT == unix.S_IFREG && st.Nlink == 1
}

func readLinuxSupervisorInput(path string, limit int) ([]byte, error) {
	file, err := openLinuxSupervisorPath(path, false, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
	if err != nil || len(data) == 0 || len(data) > limit {
		return nil, errBootstrapCustody
	}
	return data, nil
}

func linuxInstalledDigest(data []byte, pin string) bool {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:]) == pin
}
