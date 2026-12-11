package launchfd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"golang.org/x/sys/unix"
)

var errStage = errors.New("native launch stage refused")

const confined = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV
const procAttributes = unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NOEXEC
const capsuleSeals = unix.F_SEAL_WRITE | unix.F_SEAL_GROW | unix.F_SEAL_SHRINK | unix.F_SEAL_SEAL | unix.F_SEAL_EXEC

// detachedProc runs only in the privileged stage's private mount namespace.
// scratch has already been selected by the installed host profile. It is not
// an input from a command or capsule. Returned procfs is detached and owned.
func detachedProc(scratch string) (_ *os.File, identity MountIdentity, err error) {
	if !filepath.IsAbs(scratch) || filepath.Clean(scratch) != scratch || unix.Geteuid() != 0 {
		return nil, MountIdentity{}, errStage
	}
	ctx, err := unix.Fsopen("proc", unix.FSOPEN_CLOEXEC)
	if err != nil {
		return nil, MountIdentity{}, errStage
	}
	defer closeFD(ctx)
	if unix.FsconfigCreate(ctx) != nil {
		return nil, MountIdentity{}, errStage
	}
	mount, err := unix.Fsmount(ctx, unix.FSMOUNT_CLOEXEC, procAttributes)
	if err != nil {
		return nil, MountIdentity{}, errStage
	}
	defer func() { closeFD(mount) }()
	// Never change propagation in the launch parent's namespace. The fresh
	// proc descriptor is kernel-owned even before attachment; do not consult
	// ambient /proc or use statmount on this original fsmount handle.
	self, parent := unix.Getpid(), unix.Getppid()
	selfNS, parentNS := namespaceLink(mount, self, "mnt"), namespaceLink(mount, parent, "mnt")
	// Linux nsfs UAPI's USER_NS_INIT_INO and PID_NS_INIT_INO.
	if selfNS == "" || parentNS == "" || selfNS == parentNS ||
		namespaceLink(mount, self, "user") != "user:[4026531837]" ||
		namespaceLink(mount, self, "pid") != "pid:[4026531836]" ||
		unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, "") != nil {
		return nil, MountIdentity{}, errStage
	}
	var original unix.Statx_t
	const mask = unix.STATX_INO | unix.STATX_MNT_ID_UNIQUE
	if unix.Statx(mount, "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, mask, &original) != nil || original.Mask&mask != mask {
		return nil, MountIdentity{}, errStage
	}
	target, err := os.MkdirTemp(scratch, "proc-")
	if err != nil {
		return nil, MountIdentity{}, errStage
	}
	attached := false
	keep := false
	defer func() {
		if !keep {
			if attached {
				_ = unix.Unmount(target, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW)
			}
			_ = os.Remove(target)
		}
	}()
	mp, err := unix.Open(target, unix.O_PATH|unix.O_NOFOLLOW|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, MountIdentity{}, errStage
	}
	err = unix.MoveMount(mount, "", mp, "", unix.MOVE_MOUNT_F_EMPTY_PATH|unix.MOVE_MOUNT_T_EMPTY_PATH)
	closeFD(mp)
	if err != nil {
		return nil, MountIdentity{}, errStage
	}
	attached = true
	fd, err := unix.Open(target, unix.O_PATH|unix.O_NOFOLLOW|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, MountIdentity{}, errStage
	}
	defer func() {
		if !keep {
			closeFD(fd)
		}
	}()
	closeFD(mount)
	mount = -1
	if unix.Unmount(target, unix.MNT_DETACH|unix.UMOUNT_NOFOLLOW) != nil {
		return nil, MountIdentity{}, errStage
	}
	attached = false
	if os.Remove(target) != nil {
		return nil, MountIdentity{}, errStage
	}
	m, ok := InspectMount(fd, unix.PROC_SUPER_MAGIC, "proc")
	if !ok || m.Parent != m.Identity.MountID || m.Attributes&procAttributes != procAttributes ||
		!m.Directory(fd, 1) || m.Identity.MountID != original.Mnt_id || m.Identity.Inode != original.Ino {
		return nil, MountIdentity{}, errStage
	}
	keep = true
	return os.NewFile(uintptr(fd), "detached proc anchor"), m.Identity, nil
}

func namespaceLink(proc, pid int, name string) string {
	if pid <= 0 {
		return ""
	}
	dir, err := openConfined(proc, strconv.Itoa(pid)+"/ns", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return ""
	}
	defer closeFD(dir)
	var link [64]byte
	n, err := unix.Readlinkat(dir, name, link[:])
	if err != nil || n == len(link) {
		return ""
	}
	return string(link[:n])
}

// sealedRecord materializes bounded bytes and returns only a read-only view
// of the same sealed inode. It is private: not a generic capsule issuer.
func sealedRecord(proc *os.File, data []byte, limit int) (*os.File, error) {
	if len(data) == 0 || len(data) > limit || unix.Geteuid() != 0 {
		return nil, errStage
	}
	fd, err := unix.MemfdCreate("agent-board-launch", unix.MFD_CLOEXEC|unix.MFD_NOEXEC_SEAL|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, errStage
	}
	defer closeFD(fd)
	if unix.Fchmod(fd, 0400) != nil || writeAll(fd, data) != nil {
		return nil, errStage
	}
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_ADD_SEALS, capsuleSeals); err != nil {
		return nil, errStage
	}
	root := int(proc.Fd())
	pid := strconv.Itoa(unix.Getpid())
	var self [32]byte
	n, err := unix.Readlinkat(root, "self", self[:])
	if err != nil || string(self[:n]) != pid {
		return nil, errStage
	}
	fds, err := openConfined(root, pid+"/fd", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return nil, errStage
	}
	defer closeFD(fds)
	// Only this locally generated kernel magic link may be followed.
	ro, err := unix.Openat(fds, strconv.Itoa(fd), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, errStage
	}
	var a, b unix.Stat_t
	if unix.Fstat(fd, &a) != nil || unix.Fstat(ro, &b) != nil || a.Dev != b.Dev || a.Ino != b.Ino ||
		b.Nlink != 0 || b.Uid != 0 || b.Mode != unix.S_IFREG|0400 || b.Size != int64(len(data)) {
		closeFD(ro)
		return nil, errStage
	}
	return os.NewFile(uintptr(ro), "sealed native record"), nil
}

// ext4Root validates a descriptor opened in the final stage namespace. The
// separately pinned installed ext4 object supplies the generation-bearing ID.
func ext4Root(fd int, installed fileIdentity) (MountIdentity, error) {
	m, ok := InspectMount(fd, unix.EXT4_SUPER_MAGIC, "ext4")
	var st unix.Stat_t
	if !ok || m.Parent == m.Identity.MountID || !m.Directory(fd, 2) || unix.Fstat(fd, &st) != nil ||
		st.Uid != 0 || st.Mode&0022 != 0 || installed == (fileIdentity{}) || installed != identityOnExt4(fd) {
		return MountIdentity{}, errStage
	}
	return m.Identity, nil
}

type fileIdentity struct {
	device uint64
	typ    int32
	handle string
}

func identityOnExt4(fd int) fileIdentity {
	const atHandleFID = 0x200
	h, _, err := unix.NameToHandleAt(fd, "", unix.AT_EMPTY_PATH|atHandleFID)
	var st unix.Stat_t
	if err != nil || h.Size() == 0 || h.Size() > 128 || unix.Fstat(fd, &st) != nil {
		return fileIdentity{}
	}
	return fileIdentity{device: st.Dev, typ: h.Type(), handle: string(h.Bytes())}
}

func openConfined(parent int, name string, flags uint64) (int, error) {
	return unix.Openat2(parent, name, &unix.OpenHow{Flags: flags | unix.O_CLOEXEC, Resolve: confined})
}

func closeFD(fd int) {
	if fd >= 0 {
		_ = unix.Close(fd)
	}
}

func writeAll(fd int, data []byte) error {
	for len(data) > 0 {
		n, err := unix.Write(fd, data)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
