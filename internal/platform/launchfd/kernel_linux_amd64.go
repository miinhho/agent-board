// Package launchfd implements native Linux launch descriptor mechanics. It
// does not decide which vault revision, role, or database to activate.
package launchfd

import (
	"encoding/binary"
	"unsafe"

	"golang.org/x/sys/unix"
)

type MountIdentity struct {
	MountID  uint64 `json:"mount_id"`
	LegacyID uint32 `json:"legacy_mount_id"`
	Major    uint32 `json:"major"`
	Minor    uint32 `json:"minor"`
	Inode    uint64 `json:"inode"`
}

type Mount struct {
	Identity           MountIdentity
	Parent, Attributes uint64
}

func InspectMount(fd int, magic uint64, name string) (Mount, bool) {
	// Linux v7.0 UAPI on amd64: mnt_id_req v0 and the fixed statmount
	// header followed by strings. Only basic fields and the kernel FS type
	// are requested; mount options/source/path can invoke filesystem hooks.
	const byFD = 1
	const mask = 1 | 2 | 0x20 // STATMOUNT_SB_BASIC | STATMOUNT_MNT_BASIC | STATMOUNT_FS_TYPE
	const fixedSize = 512
	var req [24]byte
	var out [fixedSize + 64]byte
	le := binary.LittleEndian
	le.PutUint32(req[:4], uint32(len(req)))
	le.PutUint32(req[4:8], uint32(fd))
	le.PutUint64(req[16:24], mask)
	_, _, errno := unix.Syscall6(unix.SYS_STATMOUNT, uintptr(unsafe.Pointer(&req[0])), uintptr(unsafe.Pointer(&out[0])), uintptr(len(out)), byFD, 0, 0)
	if errno != 0 {
		return Mount{}, false
	}
	size, str := int(le.Uint32(out[:4])), fixedSize+int(le.Uint32(out[36:40]))
	if size > len(out) || str >= size || str+len(name) >= size || out[str+len(name)] != 0 ||
		string(out[str:str+len(name)]) != name || le.Uint64(out[8:16])&mask != mask ||
		le.Uint64(out[24:32]) != magic || le.Uint64(out[64:72])&unix.MOUNT_ATTR_IDMAP != 0 {
		return Mount{}, false
	}
	return Mount{
		Identity: MountIdentity{MountID: le.Uint64(out[40:48]), LegacyID: le.Uint32(out[56:60]),
			Major: le.Uint32(out[16:20]), Minor: le.Uint32(out[20:24])},
		Parent: le.Uint64(out[48:56]), Attributes: le.Uint64(out[64:72]),
	}, true
}

// Directory is called only after the restricted mount type check succeeded.
func (m *Mount) Directory(fd int, root uint64) bool {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	const mask = unix.STATX_TYPE | unix.STATX_INO | unix.STATX_MNT_ID_UNIQUE
	var st unix.Statx_t
	if err != nil || flags&unix.O_PATH == 0 ||
		unix.Statx(fd, "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, mask, &st) != nil || st.Mask&mask != mask ||
		st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Ino != root || st.Mnt_id != m.Identity.MountID {
		return false
	}
	m.Identity.Inode = st.Ino
	return true
}

// PIDAlive reports whether the supplied pidfd denotes a live process.
func PIDAlive(fd int) bool {
	if fd < 0 {
		return false
	}
	poll := [...]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(poll[:], 0)
	return err == nil && n == 0
}
