package vault

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	vaultLockName    = "writer.lock"
	maxVaultRecord   = 8 << 10
	writerResolve    = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	writerStatFields = unix.STATX_TYPE | unix.STATX_MODE | unix.STATX_NLINK | unix.STATX_UID | unix.STATX_GID | unix.STATX_INO | unix.STATX_MNT_ID
)

// LinuxVaultWriteProfile comes from the trusted supervisor, not deployment JSON.
// The supervisor must qualify this exact local ext4 stack, including ordered
// journaling, flush behavior, ACL visibility and no ID-mapping. The kernel and
// pinned filesystem checks here do not attest physical locality or durability.
type LinuxVaultWriteProfile struct {
	Root *os.File
	// Staging is a separate immediate child of Root, owned by the
	// calling actor with mode 02700 and the dedicated daemon GID.
	Staging        *os.File
	KernelRelease  string
	ProvisionerUID uint32
	CustodianUID   uint32
	DaemonGID      uint32
}

// OpenLinuxVaultWriter borrows both directory handles and the already-connected
// custodian seqpacket channel; the supervisor retains ownership. The validator
// is the deployment's offline, purpose-specific snapshot validation.
func OpenLinuxVaultWriter(profile LinuxVaultWriteProfile, control, locations *os.File, binding Binding, custody *LinuxVaultCustodyChannel, validate func(*Snapshot) error) (*LinuxVaultWriter, error) {
	w, err := openLinuxVaultPaths(profile, control, locations, binding)
	if err != nil {
		return nil, err
	}
	fs := w.control.profile
	if validate == nil || (custody != nil && (custody.peer != profile.CustodianUID || custody.gid != profile.DaemonGID ||
		custody.profile == nil || custody.profile.mountID != fs.mountID || custody.profile.major != fs.major || custody.profile.minor != fs.minor)) {
		return nil, ErrWriterProfile
	}
	w.custody, w.validate = custody, validate
	if err := w.holdOwner(); err != nil {
		return nil, err
	}
	if _, err := w.loadAdmission(); err != nil {
		_ = w.Close()
		return nil, err
	}
	return w, nil
}

func openLinuxVaultPaths(profile LinuxVaultWriteProfile, control, locations *os.File, binding Binding) (*LinuxVaultWriter, error) {
	verified, err := verifyWriterProfile(profile, profile.ProvisionerUID)
	if err != nil {
		return nil, err
	}
	binding, err = normalizeBinding(binding)
	if err != nil {
		return nil, err
	}
	book, err := verified.primaryDirectory(control, profile.ProvisionerUID, profile.DaemonGID)
	if err != nil {
		return nil, err
	}
	cells, err := verified.primaryDirectory(locations, profile.ProvisionerUID, profile.DaemonGID)
	if err != nil {
		return nil, err
	}
	left, err1 := writerStat(book.file)
	right, err2 := writerStat(cells.file)
	if err1 != nil || err2 != nil || left.Ino == right.Ino {
		return nil, ErrWriterProfile
	}
	return &LinuxVaultWriter{control: book, locations: cells, binding: binding}, nil
}

// InstallLinuxVaultAuthority is an offline supervisor action for a separately
// enrolled pristine authority directory. It never repairs an existing lock
// or looks for a previous authority. Do not call it as error recovery.
func InstallLinuxVaultAuthority(profile LinuxVaultWriteProfile, control *os.File, binding Binding) error {
	verified, err := verifyWriterProfile(profile, profile.ProvisionerUID)
	if err != nil {
		return err
	}
	dir, err := verified.primaryDirectory(control, profile.ProvisionerUID, profile.DaemonGID)
	if err != nil {
		return err
	}
	binding, err = normalizeBinding(binding)
	if err != nil {
		return err
	}
	if err := dir.installLock(); err != nil {
		return err
	}
	return dir.lock(func() error {
		return dir.saveRecord(admissionName, vaultAdmission{Version: 1, Scope: binding.ScopeID, Roles: binding.Roles, Phase: unassigned}, false)
	})
}

// NewLocation installs a unique location and its permanent lock. Enrollment or
// recovery is a separate explicit decision; an interrupted creation is inert.
func (w *LinuxVaultWriter) NewLocation(deployment EntryID) (VaultEnrollment, error) {
	return w.newLocation(deployment, nil)
}

// NewRecoveryLocation is an explicitly requested inert replacement for the
// exact old enrollment. It cannot select a vault or authorize ordinary writes.
func (w *LinuxVaultWriter) NewRecoveryLocation(old VaultEnrollment, deployment EntryID) (VaultEnrollment, error) {
	return w.newLocation(deployment, &old)
}

func (w *LinuxVaultWriter) newLocation(deployment EntryID, recoveringOld *VaultEnrollment) (VaultEnrollment, error) {
	if !validID(deployment) {
		return VaultEnrollment{}, ErrWriterState
	}
	var location VaultEnrollment
	err := w.ownerOperation(recoveringOld != nil, func(a vaultAdmission) error {
		if recoveringOld != nil && (a.Location != *recoveringOld || a.Phase != established || a.Reservation != (VaultRevision{})) {
			return ErrWriterConflict
		}
		id, err := newVaultID()
		if err != nil {
			return err
		}
		staging := w.locations.profile.staging
		stageFD := int(staging.Fd())
		if err := unix.Mkdirat(stageFD, string(id), 0700); err != nil {
			return ErrWriterStorage
		}
		defer func() { _ = unix.Unlinkat(stageFD, string(id), unix.AT_REMOVEDIR) }()
		dir, err := openWriterAt(stageFD, string(id), unix.O_RDONLY|unix.O_DIRECTORY, 0)
		if err != nil {
			return ErrWriterStorage
		}
		defer closeWriterHandle(dir)
		promoted := false
		defer func() {
			if !promoted {
				_ = unix.Unlinkat(int(dir.Fd()), locationName, 0)
				_ = unix.Unlinkat(int(dir.Fd()), vaultLockName, 0)
			}
		}()
		if dir.Chmod(0750) != nil {
			return ErrWriterStorage
		}
		child, err := w.locations.profile.directory(dir, w.locations.owner, w.locations.gid)
		if err != nil {
			return err
		}
		if err := child.installLock(); err != nil {
			return err
		}
		location = VaultEnrollment{Location: id, Deployment: deployment}
		if err := child.saveRecord(locationName, location, false); err != nil {
			return err
		}
		if err := unix.Renameat2(stageFD, string(id), w.locations.fd(), string(id), unix.RENAME_NOREPLACE); err != nil {
			return ErrWriterStorage
		}
		promoted = true
		if staging.Sync() != nil || w.locations.sync() != nil {
			return ErrWriterStorage
		}
		return nil
	})
	if err != nil {
		return VaultEnrollment{}, err
	}
	return location, nil
}

// LinuxVaultBundleSelector and LinuxVaultIdentitySelector express the immutable
// layout below the trusted ext4 root. The launcher provides fixed custody roots;
// neither selector is allowed to choose the supervisor's mount or identity.
func LinuxVaultBundleSelector(locationRoot string, enrollment VaultEnrollment, revision VaultRevision) string {
	return locationRoot + "/" + string(enrollment.Location) + "/" + bundleName(revision.ID)
}

func LinuxVaultIdentitySelector(identityRoot string, revision VaultRevision) string {
	return identityRoot + "/" + identityName(revision.Identity)
}

type vaultWriterFS struct {
	mountID      uint64
	major, minor uint32
	staging      *os.File
	beforeSync   func(*os.File) error
}

type vaultDir struct {
	file       *os.File
	profile    *vaultWriterFS
	owner, gid uint32
}

const (
	// ext4 generic_encode_ino32_fh without AT_HANDLE_CONNECTABLE.
	ext4IdentityHandleType  = 1 // FILEID_INO32_GEN
	ext4IdentityHandleBytes = 8 // two u32s: inode number and generation
)

// LinuxVaultIdentityObject identifies an approved ext4 object, not its contents.
// It does not confer permission to open the object.
type LinuxVaultIdentityObject struct {
	Filesystem [2]int32 `json:"filesystem"`
	HandleType int32    `json:"handle_type"`
	Handle     string   `json:"handle"`
}

func (o LinuxVaultIdentityObject) valid() bool {
	return o.HandleType == ext4IdentityHandleType && len(o.Handle) == 2*ext4IdentityHandleBytes && isLowerHex(o.Handle)
}

func writerIdentityID(file *os.File) (LinuxVaultIdentityObject, error) {
	// AT_HANDLE_FID (Linux >=6.5) identifies the already held object and
	// does not grant open-by-handle privileges. ext4 encodes inode generation.
	const handleFID = 0x200
	fd := int(file.Fd())
	handle, _, err := unix.NameToHandleAt(fd, "", unix.AT_EMPTY_PATH|handleFID)
	var fs unix.Statfs_t
	if err != nil || handle.Type() != ext4IdentityHandleType || handle.Size() != ext4IdentityHandleBytes ||
		unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.EXT4_SUPER_MAGIC {
		return LinuxVaultIdentityObject{}, ErrWriterCustody
	}
	return LinuxVaultIdentityObject{Filesystem: fs.Fsid.Val, HandleType: handle.Type(), Handle: hex.EncodeToString(handle.Bytes())}, nil
}

func verifyWriterProfile(profile LinuxVaultWriteProfile, actor uint32) (*vaultWriterFS, error) {
	if profile.Root == nil || profile.KernelRelease == "" || profile.ProvisionerUID == 0 || profile.CustodianUID == 0 || profile.DaemonGID == 0 ||
		profile.ProvisionerUID == profile.CustodianUID || actor != uint32(unix.Getuid()) || actor != uint32(unix.Geteuid()) {
		return nil, ErrWriterProfile
	}
	groups, err := unix.Getgroups()
	if err != nil || uint32(unix.Getgid()) == profile.DaemonGID || uint32(unix.Getegid()) == profile.DaemonGID {
		return nil, ErrWriterProfile
	}
	for _, gid := range groups {
		if uint32(gid) == profile.DaemonGID {
			return nil, ErrWriterProfile
		}
	}
	var uts unix.Utsname
	var fs unix.Statfs_t
	st, err := writerStat(profile.Root)
	fd := int(profile.Root.Fd())
	if err != nil || unix.Uname(&uts) != nil || unix.ByteSliceToString(uts.Release[:]) != profile.KernelRelease ||
		unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.EXT4_SUPER_MAGIC || fs.Flags&unix.ST_RDONLY != 0 ||
		st.Ino != 2 || st.Uid != 0 || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0022 != 0 || !writerACLAbsent(fd, true) {
		return nil, ErrWriterProfile
	}
	verified := &vaultWriterFS{mountID: st.Mnt_id, major: st.Dev_major, minor: st.Dev_minor}
	if profile.Staging == nil {
		return nil, ErrWriterProfile
	}
	stage, err := writerStat(profile.Staging)
	if err != nil || !verified.onMount(stage) || stage.Uid != actor || stage.Gid != profile.DaemonGID ||
		stage.Mode != unix.S_IFDIR|unix.S_ISGID|0700 || !writerACLAbsent(int(profile.Staging.Fd()), true) ||
		!verified.directMountChild(profile.Staging) {
		return nil, ErrWriterProfile
	}
	verified.staging = profile.Staging
	return verified, nil
}

func (fs *vaultWriterFS) onMount(st unix.Statx_t) bool {
	return fs.mountID == st.Mnt_id && fs.major == st.Dev_major && fs.minor == st.Dev_minor
}

func (fs *vaultWriterFS) primaryDirectory(file *os.File, owner, gid uint32) (vaultDir, error) {
	dir, err := fs.directory(file, owner, gid)
	if err != nil {
		return vaultDir{}, err
	}
	if !fs.directMountChild(file) {
		return vaultDir{}, ErrWriterProfile
	}
	return dir, nil
}

func (fs *vaultWriterFS) directMountChild(file *os.File) bool {
	// Primary directories are direct children of the pinned, root-owned mount
	// anchor. The fixed ".." lookup cannot resolve a selector or cross a mount.
	parent, err := unix.Openat2(int(file.Fd()), "..", &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return false
	}
	root := os.NewFile(uintptr(parent), "vault writer mount root")
	defer closeWriterHandle(root)
	st, err := writerStat(root)
	return err == nil && fs.onMount(st) && st.Ino == 2 && st.Uid == 0 && st.Mode&0022 == 0 && writerACLAbsent(parent, true)
}

func (fs *vaultWriterFS) directory(file *os.File, owner, gid uint32) (vaultDir, error) {
	if file == nil {
		return vaultDir{}, ErrWriterProfile
	}
	st, err := writerStat(file)
	if err != nil || !fs.onMount(st) || st.Uid != owner || st.Gid != gid || st.Mode&^0750 != unix.S_IFDIR ||
		st.Mode&0700 != 0700 || !writerACLAbsent(int(file.Fd()), true) {
		return vaultDir{}, ErrWriterProfile
	}
	return vaultDir{file: file, profile: fs, owner: owner, gid: gid}, nil
}

func (d vaultDir) fd() int { return int(d.file.Fd()) }

func (d vaultDir) child(name string) (vaultDir, error) {
	file, err := openWriterAt(d.fd(), name, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		return vaultDir{}, ErrWriterState
	}
	child, err := d.profile.directory(file, d.owner, d.gid)
	if err != nil {
		_ = file.Close()
	}
	return child, err
}

func (d vaultDir) open(name string) (*os.File, error) {
	file, err := openWriterAt(d.fd(), name, unix.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	if !d.validFile(file, writerSharedLeaf(name)) {
		_ = file.Close()
		return nil, ErrWriterState
	}
	return file, nil
}

func (d vaultDir) validFile(file *os.File, shared bool) bool {
	st, err := writerStat(file)
	if err != nil || !d.profile.onMount(st) || st.Nlink != 1 || st.Uid != d.owner || !writerACLAbsent(int(file.Fd()), false) {
		return false
	}
	if shared {
		return st.Gid == d.gid && st.Mode == unix.S_IFREG|0640
	}
	return st.Mode == unix.S_IFREG|0600
}

func (d vaultDir) create(name string) (*os.File, error) {
	file, err := openWriterAt(d.fd(), name, unix.O_CREAT|unix.O_EXCL|unix.O_RDWR, 0600)
	if err != nil {
		return nil, ErrWriterStorage
	}
	if file.Chmod(0600) != nil || !d.validFile(file, false) {
		_ = file.Close()
		_ = unix.Unlinkat(d.fd(), name, 0)
		return nil, ErrWriterProfile
	}
	return file, nil
}

func (d vaultDir) sync() error {
	if d.profile.beforeSync != nil {
		if err := d.profile.beforeSync(d.file); err != nil {
			return err
		}
	}
	return d.file.Sync()
}

func (d vaultDir) installLock() error {
	file, err := d.create(vaultLockName)
	if err != nil {
		return err
	}
	fileSync, closeErr := file.Sync(), file.Close()
	if fileSync != nil || closeErr != nil || d.sync() != nil {
		return ErrWriterStorage
	}
	return nil
}

func (d vaultDir) lock(action func() error) error {
	lock, err := d.acquireLock()
	if err != nil {
		return err
	}
	defer closeWriterHandle(lock)
	return action()
}

func (d vaultDir) acquireLock() (*os.File, error) {
	lock, err := d.open(vaultLockName)
	if err != nil {
		return nil, ErrWriterState
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		closeWriterHandle(lock)
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, ErrWriterBusy
		}
		return nil, ErrWriterStorage
	}
	return lock, nil
}

func (d vaultDir) publish(name string, replace bool, write, verify func(*os.File) error) error {
	id, err := newVaultID()
	if err != nil {
		return err
	}
	tmp := ".candidate-" + string(id)
	shared := writerSharedLeaf(name)
	source := d
	if shared {
		source.file = d.profile.staging
	}
	file, err := source.create(tmp)
	if err != nil {
		return err
	}
	defer closeWriterHandle(file)
	defer func() { _ = unix.Unlinkat(source.fd(), tmp, 0) }()
	if err := write(file); err != nil {
		return err
	}
	if shared && (file.Chmod(0640) != nil || !d.validFile(file, true)) {
		return ErrWriterStorage
	}
	if file.Sync() != nil {
		return ErrWriterStorage
	}
	if verify != nil {
		if err := verify(file); err != nil {
			return err
		}
	}
	if !shared && file.Close() != nil {
		return ErrWriterStorage
	}
	flags := uint(unix.RENAME_NOREPLACE)
	if replace {
		flags = 0
	}
	if err := unix.Renameat2(source.fd(), tmp, d.fd(), name, flags); err != nil {
		switch {
		case errors.Is(err, unix.EEXIST):
			return ErrWriterConflict
		case errors.Is(err, unix.ENOSPC), errors.Is(err, unix.EDQUOT), errors.Is(err, unix.EROFS), errors.Is(err, unix.EACCES), errors.Is(err, unix.EPERM):
			return ErrWriterStorage
		default:
			return ErrWriterIndeterminate
		}
	}
	if shared && (!d.validFile(file, true) || file.Close() != nil) {
		return ErrWriterIndeterminate
	}
	if (shared && source.sync() != nil) || d.sync() != nil {
		return ErrWriterIndeterminate
	}
	return nil
}

func (d vaultDir) reserveEnrollment(expected vaultEnrollmentUse) error {
	var recorded vaultEnrollmentUse
	err := d.loadRecord(enrolledName, &recorded)
	if errors.Is(err, os.ErrNotExist) {
		return d.saveRecord(enrolledName, expected, false)
	}
	if err != nil || recorded != expected {
		return ErrWriterConflict
	}
	// An exact retry may have survived a lost directory barrier. Recommit
	// the authorization before referring to the location from admission.
	return d.saveRecord(enrolledName, expected, true)
}

func writerSharedLeaf(name string) bool {
	return strings.HasPrefix(name, "bundle-") || strings.HasPrefix(name, "identity-")
}

func (d vaultDir) saveRecord(name string, value any, replace bool) error {
	data, err := json.Marshal(value)
	if err != nil || len(data) > maxVaultRecord {
		return ErrWriterState
	}
	return d.publish(name, replace, func(file *os.File) error {
		if _, err := file.Write(data); err != nil {
			return ErrWriterStorage
		}
		return nil
	}, nil)
}

func (d vaultDir) loadRecord(name string, out any) error {
	file, err := d.open(name)
	if err != nil {
		return err
	}
	defer closeWriterHandle(file)

	data, err := readWriterFile(file, maxVaultRecord)
	if err != nil {
		return err
	}
	return parseVaultRecord(data, out)
}

func newVaultID() (EntryID, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", ErrWriterStorage
	}
	return EntryID(hex.EncodeToString(buf[:])), nil
}

func openWriterAt(dir int, name string, flags uint64, mode uint64) (*os.File, error) {
	fd, err := unix.Openat2(dir, name, &unix.OpenHow{Flags: flags | unix.O_CLOEXEC, Mode: mode, Resolve: writerResolve})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "vault writer object"), nil
}

func writerStat(file *os.File) (unix.Statx_t, error) {
	var st unix.Statx_t
	if err := unix.Statx(int(file.Fd()), "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, writerStatFields, &st); err != nil || st.Mask&writerStatFields != writerStatFields {
		return st, ErrWriterProfile
	}
	return st, nil
}

func writerACLAbsent(fd int, directory bool) bool {
	_, err := unix.Fgetxattr(fd, "system.posix_acl_access", nil)
	if !errors.Is(err, unix.ENODATA) {
		return false
	}
	if directory {
		_, err = unix.Fgetxattr(fd, "system.posix_acl_default", nil)
	}
	return errors.Is(err, unix.ENODATA)
}

func readWriterFile(file *os.File, max int) ([]byte, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, ErrWriterStorage
	}
	data, err := io.ReadAll(&boundedReader{src: file, remaining: max})
	if err != nil {
		return nil, ErrWriterState
	}
	return data, nil
}
