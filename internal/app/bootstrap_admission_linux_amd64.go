package app

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"unsafe"

	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/unix"
)

const (
	linuxLaunchMagic      = "ABLFDA1\n"
	linuxLaunchHeaderSize = len(linuxLaunchMagic) + 8
	maxLinuxLaunchBody    = 768 << 10 // Base64 for the manifest and seven bounded public inputs, plus metadata.
	linuxLaunchSeals      = unix.F_SEAL_WRITE | unix.F_SEAL_GROW | unix.F_SEAL_SHRINK | unix.F_SEAL_SEAL | unix.F_SEAL_EXEC
	linuxProcResolve      = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS | unix.RESOLVE_NO_XDEV
)

// The fixed little-endian prefix contains only the version magic and two FD
// indices. The rest is strict JSON and is not decoded before procfs proves the
// capsule's apparent UID 0 is in the initial user namespace.
type linuxLaunchRecord struct {
	ManifestPath  string                      `json:"manifest_path"`
	Manifest      linuxLaunchInput            `json:"manifest"`
	Public        map[string]linuxLaunchInput `json:"public"`
	Epoch         string                      `json:"epoch"`
	Deployment    string                      `json:"deployment"`
	Location      string                      `json:"location"`
	Revision      string                      `json:"revision"`
	Generation    uint64                      `json:"generation"`
	Scope         string                      `json:"scope"`
	Roles         []string                    `json:"roles"`
	Bundle        string                      `json:"bundle"`
	Identity      string                      `json:"identity"`
	CiphertextPin string                      `json:"ciphertext_sha256"`
	IdentityPin   string                      `json:"identity_sha256"`
	Custody       linuxLaunchCustody          `json:"custody"`
	Self          linuxLaunchPID              `json:"self"`
	Parent        linuxLaunchPID              `json:"parent"`
	Owner         linuxLaunchPID              `json:"owner"`
	Proc          linuxLaunchAnchor           `json:"proc"`
	Ext4          linuxLaunchAnchor           `json:"ext4"`
	LocalExt4     bool                        `json:"local_ext4"`
	DetachedProc  bool                        `json:"detached_proc"`
}

type linuxLaunchInput struct {
	Path string `json:"path"`
	Pin  string `json:"sha256"`
	Data []byte `json:"data"`
}

type linuxLaunchCustody struct {
	Provisioner uint32 `json:"provisioner_uid"`
	Custodian   uint32 `json:"custodian_uid"`
	Daemon      uint32 `json:"daemon_uid"`
	Group       uint32 `json:"daemon_gid"`
}

type linuxLaunchPID struct {
	PID    int32  `json:"pid"`
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

type linuxLaunchAnchor struct {
	MountID  uint64 `json:"mount_id"`
	LegacyID uint32 `json:"legacy_mount_id"`
	Major    uint32 `json:"major"`
	Minor    uint32 `json:"minor"`
	Inode    uint64 `json:"inode"`
}

func (linuxLaunchRecord) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Linux launch record]")
}

type linuxLaunchAdmission struct {
	record        linuxLaunchRecord
	anchors       vault.LinuxVaultAnchors
	parent, owner int // pinned kernel pidfds; -1 after close
}

func (linuxLaunchAdmission) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Linux launch admission]")
}

func (a *linuxLaunchAdmission) close() {
	for _, fd := range [...]int{a.anchors.ProcRootFD, a.anchors.MountRootFD, a.parent, a.owner} {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}
	a.anchors.ProcRootFD, a.anchors.MountRootFD, a.parent, a.owner = -1, -1, -1, -1
}

func (a *linuxLaunchAdmission) live() bool {
	return unix.Getppid() == int(a.record.Parent.PID) && linuxLaunchPIDAlive(a.parent) && linuxLaunchPIDAlive(a.owner)
}

// readLinuxLaunchAdmission is only for a freshly exec'd process with the
// launcher's isolated FD table. It consumes the control FD and owns the two
// imported descriptors once a fixed header is accepted. On success the caller
// must close the result and recheck live() before reporting success. It opens
// no deployment pathname and does not parse the manifest or activate services.
func readLinuxLaunchAdmission(control int, label string) (_ *linuxLaunchAdmission, err error) {
	defer func() { _ = unix.Close(control) }()
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	size, err := linuxLaunchCapsuleSize(control)
	if err != nil {
		return nil, err
	}
	var header [linuxLaunchHeaderSize]byte
	if !linuxLaunchReadAt(control, header[:], 0) {
		return nil, errBootstrapCustody
	}
	proc, ext4, ok := linuxLaunchFDs(header[:], control)
	if !ok {
		return nil, errBootstrapCustody
	}
	a := &linuxLaunchAdmission{anchors: vault.LinuxVaultAnchors{ProcRootFD: proc, MountRootFD: ext4}, parent: -1, owner: -1}
	defer func() {
		if err != nil {
			a.close()
		}
	}()
	for _, fd := range [...]int{proc, ext4} {
		if _, flagErr := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); flagErr != nil {
			return nil, errBootstrapCustody
		}
	}
	procMount, ok := linuxLaunchStatMount(proc, unix.PROC_SUPER_MAGIC, "proc")
	const procFlags = unix.MOUNT_ATTR_NODEV | unix.MOUNT_ATTR_NOSUID | unix.MOUNT_ATTR_NOEXEC
	if !ok || procMount.parent != procMount.anchor.MountID || procMount.attributes&procFlags != procFlags ||
		!procMount.directory(proc, 1) || !linuxLaunchInitialNamespace(proc) {
		return nil, errBootstrapCustody
	}
	body := make([]byte, size-linuxLaunchHeaderSize)
	defer clear(body)
	if !linuxLaunchReadAt(control, body, int64(linuxLaunchHeaderSize)) {
		return nil, errBootstrapCustody
	}
	a.record, err = decodeLinuxLaunchRecord(body, label)
	if err != nil {
		return nil, err
	}
	r := &a.record
	if procMount.anchor != r.Proc || !r.Custody.matchesDaemon() ||
		int(r.Self.PID) != unix.Getpid() || int(r.Parent.PID) != unix.Getppid() {
		return nil, errBootstrapCustody
	}
	self, ok := r.Self.open()
	if !ok {
		return nil, errBootstrapCustody
	}
	_ = unix.Close(self)
	if a.parent, ok = r.Parent.open(); !ok {
		return nil, errBootstrapCustody
	}
	if a.owner, ok = r.Owner.open(); !ok {
		return nil, errBootstrapCustody
	}
	ext4Mount, ok := linuxLaunchStatMount(ext4, unix.EXT4_SUPER_MAGIC, "ext4")
	if !ok || !ext4Mount.directory(ext4, 2) || ext4Mount.anchor != r.Ext4 || !a.live() {
		return nil, errBootstrapCustody
	}
	a.anchors.Mount = vault.LinuxVaultMount{ID: uint64(r.Ext4.LegacyID), Major: r.Ext4.Major, Minor: r.Ext4.Minor}
	return a, nil
}

func linuxLaunchCapsuleSize(fd int) (int, error) {
	// F_GET_SEALS only inspects kernel shmem/hugetlb seals. No getattr,
	// statfs or reads may precede it on the untrusted control FD.
	seals, err := unix.FcntlInt(uintptr(fd), unix.F_GET_SEALS, 0)
	if err != nil || seals&linuxLaunchSeals != linuxLaunchSeals {
		return 0, errBootstrapCustody
	}
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	var st unix.Stat_t
	if err != nil || flags&unix.O_ACCMODE != unix.O_RDONLY || unix.Fstat(fd, &st) != nil ||
		st.Mode != unix.S_IFREG|0400 || st.Nlink != 0 || st.Uid != 0 ||
		st.Size <= int64(linuxLaunchHeaderSize) || st.Size > int64(linuxLaunchHeaderSize+maxLinuxLaunchBody) {
		return 0, errBootstrapCustody
	}
	// Ordinary tmpfs inodes start with F_SEAL_SEAL and cannot acquire the
	// required seals. Kernel shmem memfd is not idmapped and its internal
	// mount is not queryable by statmount. Fstatfs is safe *after* the seal
	// gate (only kernel shmem/hugetlb can answer it); discard hugetlb here.
	var fs unix.Statfs_t
	if unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.TMPFS_MAGIC {
		return 0, errBootstrapCustody
	}
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
		return 0, errBootstrapCustody
	}
	return int(st.Size), nil
}

func linuxLaunchReadAt(fd int, dst []byte, offset int64) bool {
	for len(dst) != 0 {
		n, err := unix.Pread(fd, dst, offset)
		if err == unix.EINTR {
			continue
		}
		if err != nil || n <= 0 {
			return false
		}
		dst = dst[n:]
		offset += int64(n)
	}
	return true
}

func linuxLaunchFDs(data []byte, control int) (proc, ext4 int, ok bool) {
	if len(data) != linuxLaunchHeaderSize || string(data[:len(linuxLaunchMagic)]) != linuxLaunchMagic {
		return 0, 0, false
	}
	proc = int(binary.LittleEndian.Uint32(data[len(linuxLaunchMagic):]))
	ext4 = int(binary.LittleEndian.Uint32(data[len(linuxLaunchMagic)+4:]))
	const maxFD = 1<<31 - 1
	return proc, ext4, proc > 2 && ext4 > 2 && proc <= maxFD && ext4 <= maxFD && proc != ext4 && proc != control && ext4 != control
}

func decodeLinuxLaunchRecord(data []byte, label string) (linuxLaunchRecord, error) {
	var r linuxLaunchRecord
	if len(data) > maxLinuxLaunchBody || !decodeBootstrapJSON(data, &r) ||
		!r.LocalExt4 || !r.DetachedProc || r.Generation == 0 || r.ManifestPath != label ||
		!filepath.IsAbs(label) || filepath.Clean(label) != label || !validLinuxLaunchPath(label) ||
		r.Manifest.Path != label || !r.Manifest.valid(maxManifestBytes) || r.Public == nil ||
		!validBootstrapName(r.Scope) || !validBootstrapHexID(r.Epoch) || !validBootstrapHexID(r.Deployment) ||
		!validBootstrapHexID(r.Location) || !validBootstrapHexID(r.Revision) ||
		!validLinuxLaunchRoles(r.Roles) || !r.Custody.valid() ||
		!validLinuxLaunchSelector(r.Bundle) || !validLinuxLaunchSelector(r.Identity) || r.Bundle == r.Identity ||
		!decodeLinuxLaunchPin(r.CiphertextPin, nil) || !decodeLinuxLaunchPin(r.IdentityPin, nil) ||
		!r.Self.valid() || !r.Parent.valid() || !r.Owner.valid() || r.Self.PID == r.Parent.PID ||
		r.Self.PID == r.Owner.PID || r.Parent.PID == r.Owner.PID ||
		!r.Proc.valid(1) || !r.Ext4.valid(2) || r.Proc.MountID == r.Ext4.MountID {
		return linuxLaunchRecord{}, errBootstrapCustody
	}
	for slot, input := range r.Public {
		if !validBootstrapPublicSlot(slot) || !input.valid(maxCertificateBytes) {
			return linuxLaunchRecord{}, errBootstrapCustody
		}
	}
	return r, nil
}

func (x linuxLaunchInput) valid(limit int) bool {
	if len(x.Data) == 0 || len(x.Data) > limit || !validLinuxLaunchPath(x.Path) {
		return false
	}
	var expected [sha256.Size]byte
	return decodeLinuxLaunchPin(x.Pin, &expected) && sha256.Sum256(x.Data) == expected
}

func decodeLinuxLaunchPin(text string, out *[sha256.Size]byte) bool {
	if len(text) != 2*sha256.Size {
		return false
	}
	for i := range len(text) {
		c := text[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	if out != nil {
		_, err := hex.Decode(out[:], []byte(text))
		return err == nil
	}
	return true
}

func validLinuxLaunchPath(path string) bool {
	return len(path) <= 4095 && !strings.ContainsRune(path, '\\') && validBootstrapFilePath(path) &&
		strings.IndexFunc(path, func(r rune) bool { return r < ' ' || r == 127 }) < 0
}

func validLinuxLaunchSelector(path string) bool {
	depth := strings.Count(path, "/") + 1
	return len(path) <= 1024 && depth >= 2 && depth <= 64 && !filepath.IsAbs(path) && validLinuxLaunchPath(path)
}

func validLinuxLaunchRoles(roles []string) bool {
	if len(roles) == 0 || len(roles) > 3 || !slices.IsSorted(roles) {
		return false
	}
	for i, role := range roles {
		switch Role(role) {
		case bootstrapAccessRole, Inbox, Workspace:
		default:
			return false
		}
		if i > 0 && roles[i-1] == role {
			return false
		}
	}
	return true
}

func (c linuxLaunchCustody) valid() bool {
	return c.Provisioner != 0 && c.Custodian != 0 && c.Daemon != 0 && c.Group != 0 &&
		c.Provisioner != c.Custodian && c.Provisioner != c.Daemon && c.Custodian != c.Daemon
}

func (c linuxLaunchCustody) matchesDaemon() bool {
	ruid, euid, suid := unix.Getresuid()
	rgid, egid, sgid := unix.Getresgid()
	fsuid, uidErr := unix.SetfsuidRetUid(-1) // -1 queries without setting.
	fsgid, gidErr := unix.SetfsgidRetGid(-1)
	groups, groupErr := unix.Getgroups()
	nnp, nnpErr := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	u, g := int(c.Daemon), int(c.Group)
	// The native Reader also checks the caller's capability sets before opening
	// vault leaves. Admission here establishes the exact enrolled daemon IDs.
	return ruid == u && euid == u && suid == u && uidErr == nil && fsuid == u &&
		rgid == g && egid == g && sgid == g && gidErr == nil && fsgid == g &&
		groupErr == nil && (len(groups) == 0 || len(groups) == 1 && groups[0] == g) && nnpErr == nil && nnp == 1
}

func (p linuxLaunchPID) valid() bool { return p.PID > 0 && p.Device != 0 && p.Inode != 0 }

func (p linuxLaunchPID) open() (int, bool) {
	fd, err := unix.PidfdOpen(int(p.PID), 0)
	if err != nil {
		return -1, false
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Dev != p.Device || st.Ino != p.Inode || !linuxLaunchPIDAlive(fd) {
		_ = unix.Close(fd)
		return -1, false
	}
	return fd, true
}

func linuxLaunchPIDAlive(fd int) bool {
	if fd < 0 {
		return false
	}
	poll := [...]unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(poll[:], 0)
	return err == nil && n == 0
}

func (a linuxLaunchAnchor) valid(root uint64) bool {
	return a.MountID != 0 && a.LegacyID != 0 && a.Inode == root
}

type linuxLaunchMount struct {
	anchor             linuxLaunchAnchor
	parent, attributes uint64
}

func linuxLaunchStatMount(fd int, magic uint64, name string) (linuxLaunchMount, bool) {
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
		return linuxLaunchMount{}, false
	}
	size, str := int(le.Uint32(out[:4])), fixedSize+int(le.Uint32(out[36:40]))
	if size > len(out) || str >= size || str+len(name) >= size || out[str+len(name)] != 0 ||
		string(out[str:str+len(name)]) != name || le.Uint64(out[8:16])&mask != mask ||
		le.Uint64(out[24:32]) != magic || le.Uint64(out[64:72])&unix.MOUNT_ATTR_IDMAP != 0 {
		return linuxLaunchMount{}, false
	}
	return linuxLaunchMount{
		anchor: linuxLaunchAnchor{MountID: le.Uint64(out[40:48]), LegacyID: le.Uint32(out[56:60]),
			Major: le.Uint32(out[16:20]), Minor: le.Uint32(out[20:24])},
		parent: le.Uint64(out[48:56]), attributes: le.Uint64(out[64:72]),
	}, true
}

// directory is called only after the restricted mount type check succeeded.
func (m *linuxLaunchMount) directory(fd int, root uint64) bool {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	const mask = unix.STATX_TYPE | unix.STATX_INO | unix.STATX_MNT_ID_UNIQUE
	var st unix.Statx_t
	if err != nil || flags&unix.O_PATH == 0 ||
		unix.Statx(fd, "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, mask, &st) != nil || st.Mask&mask != mask ||
		st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Ino != root || st.Mnt_id != m.anchor.MountID {
		return false
	}
	m.anchor.Inode = st.Ino
	return true
}

func linuxLaunchInitialNamespace(proc int) bool {
	pid := strconv.Itoa(unix.Getpid())
	var link [64]byte
	n, err := unix.Readlinkat(proc, "self", link[:])
	if err != nil || string(link[:n]) != pid {
		return false
	}
	dir, err := linuxLaunchOpenProc(proc, pid, unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return false
	}
	defer func() { _ = unix.Close(dir) }()
	ns, err := linuxLaunchOpenProc(dir, "ns", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return false
	}
	defer func() { _ = unix.Close(ns) }()
	n, err = unix.Readlinkat(ns, "user", link[:])
	// Linux v7.0 include/uapi/linux/nsfs.h: USER_NS_INIT_INO = 0xEFFFFFFD.
	if err != nil || string(link[:n]) != "user:[4026531837]" {
		return false
	}
	fd, err := linuxLaunchOpenProc(dir, "status", unix.O_RDONLY|unix.O_NONBLOCK)
	if err != nil {
		return false
	}
	defer func() { _ = unix.Close(fd) }()
	var status [16 << 10]byte
	used := 0
	for used < len(status) {
		n, err = unix.Read(fd, status[used:])
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return false
		}
		if n == 0 {
			return linuxLaunchStatus(status[:used], pid)
		}
		used += n
	}
	return false
}

func linuxLaunchOpenProc(parent int, name string, flags uint64) (int, error) {
	return unix.Openat2(parent, name, &unix.OpenHow{Flags: flags | unix.O_CLOEXEC, Resolve: linuxProcResolve})
}

func linuxLaunchStatus(status []byte, pid string) bool {
	var seen uint8
	for line := range bytes.SplitSeq(status, []byte{'\n'}) {
		field, value, _ := bytes.Cut(line, []byte{':'})
		var bit uint8
		switch string(field) {
		case "Pid":
			bit = 1
		case "NSpid":
			bit = 2
		default:
			continue
		}
		if seen&bit != 0 || string(bytes.TrimSpace(value)) != pid {
			return false
		}
		seen |= bit
	}
	return seen == 3
}
