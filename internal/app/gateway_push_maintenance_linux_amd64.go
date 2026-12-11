package app

import (
	"io"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func holdOfflineGatewaySQLite(path string) (io.Closer, error) {
	if !filepath.IsAbs(path) || !validBootstrapFilePath(path) || unix.Getuid() != unix.Geteuid() {
		return nil, errBootstrapCustody
	}
	parent := filepath.Dir(path)
	var st unix.Stat_t
	if unix.Lstat(parent, &st) != nil {
		return nil, errBootstrapCustody
	}
	return openLinuxSQLiteNamespace(linuxDirectoryPin{Path: parent, Device: st.Dev, Inode: st.Ino}, uint32(unix.Getuid()))
}
