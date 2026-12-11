//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package sqlitestate

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func hold(path string) (io.Closer, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, errState
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, errState
	}
	dir := os.NewFile(uintptr(fd), path)
	var st unix.Stat_t
	owner := uint32(os.Geteuid())
	if unix.Fstat(fd, &st) != nil || st.Uid != owner || st.Mode&0777 != 0700 || unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) != nil {
		_ = dir.Close()
		return nil, errState
	}
	// Existing databases and sidecars must not alias files outside the guard.
	for {
		names, err := dir.Readdirnames(32)
		for _, name := range names {
			if unix.Fstatat(fd, name, &st, unix.AT_SYMLINK_NOFOLLOW) != nil || st.Uid != owner ||
				st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Mode&0022 != 0 {
				_ = dir.Close()
				return nil, errState
			}
		}
		if errors.Is(err, io.EOF) {
			return dir, nil
		}
		if err != nil {
			_ = dir.Close()
			return nil, errState
		}
	}
}
