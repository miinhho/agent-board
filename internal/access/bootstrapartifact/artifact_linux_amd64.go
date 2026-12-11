package bootstrapartifact

import (
	"errors"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func openArtifact(dir *os.File) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), artifactName, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	switch {
	case errors.Is(err, unix.ENOENT):
		return nil, ErrMissing
	case errors.Is(err, unix.ELOOP):
		return nil, ErrConflict
	case err != nil:
		return nil, ErrStorage
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, ErrStorage
	}
	if st.Mode != unix.S_IFREG|0600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 || st.Size <= 0 || st.Size > maxArtifactBytes {
		_ = unix.Close(fd)
		return nil, ErrConflict
	}
	return os.NewFile(uintptr(fd), artifactName), nil
}

func publishArtifact(dir *os.File, seal func(io.Writer) error) error {
	dirFD := int(dir.Fd())
	tmp := ".first-admin-" + randomID()
	fd, err := unix.Openat(dirFD, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0600)
	if err != nil {
		return ErrStorage
	}
	defer func() { _ = unix.Unlinkat(dirFD, tmp, 0) }()
	file := os.NewFile(uintptr(fd), tmp)
	// Set the private mode exactly, including under a more restrictive umask.
	err = file.Chmod(0600)
	if err == nil {
		err = seal(file)
	}
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err != nil || closeErr != nil {
		return ErrStorage
	}
	if err := unix.Renameat2(dirFD, tmp, dirFD, artifactName, unix.RENAME_NOREPLACE); err != nil {
		if errors.Is(err, unix.EEXIST) {
			return ErrConflict
		}
		return ErrStorage
	}
	if err := dir.Sync(); err != nil {
		return ErrStorage
	}
	return nil
}
