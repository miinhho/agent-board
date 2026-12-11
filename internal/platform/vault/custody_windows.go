package vault

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	maxWinCustodyPath = 1024
	winVolumeGUID     = 1
	winReadMeta       = windows.READ_CONTROL | windows.FILE_READ_ATTRIBUTES
	winReadOnly       = windows.GENERIC_READ | windows.GENERIC_EXECUTE | windows.FILE_GENERIC_READ | windows.FILE_GENERIC_EXECUTE
)

var ErrWindowsCustody = errors.New("cannot verify Windows local vault custody")

var ntQueryVolumeInformationFile = windows.NewLazySystemDLL("ntdll.dll").NewProc("NtQueryVolumeInformationFile")

// WindowsCustody identifies the account SIDs trusted by one pinned deployment
// revision. Provisioner and custodian control the bundle and key respectively;
// the daemon is a non-owner reader. SYSTEM, Administrators and TrustedInstaller
// are trusted host principals. The deployment must ensure the daemon and other
// untrusted accounts cannot act as any of them (roles, groups or privileges).
type WindowsCustody struct {
	ProvisionerSID string
	DaemonSID      string
	CustodianSID   string
}

// WindowsVaultPins bind the exact immutable ciphertext and private identity
// bytes to an enrollment. The identity pin is restricted enrollment metadata.
type WindowsVaultPins struct{ ciphertext, identity [sha256.Size]byte }

func NewWindowsVaultPins(ciphertext, identity [sha256.Size]byte) WindowsVaultPins {
	return WindowsVaultPins{ciphertext: ciphertext, identity: identity}
}

func (WindowsVaultPins) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Windows vault pins]")
}

// ReadWindowsLocalX25519 reads one immutable pair selected by a trusted deployment
// revision. This internal reader accepts fixed local NTFS only, not projected
// mounts. It checks the current ACLs; it cannot attest previous key exposure or
// a deployment's account and group provisioning. It does not publish anything.
func ReadWindowsLocalX25519(bundlePath, identityPath string, custody WindowsCustody, pins WindowsVaultPins, expected Binding) (*Snapshot, error) {
	provisioner, daemon, custodian, err := custody.accounts()
	if err != nil {
		return nil, err
	}
	bundle, bundleDir, err := openWinVaultInput(bundlePath, provisioner, daemon)
	if err != nil {
		return nil, err
	}
	// These read-only handles have no pending writes to flush on close.
	defer func() { _ = bundle.Close() }()
	identity, identityDir, err := openWinVaultInput(identityPath, custodian, daemon)
	if err != nil {
		return nil, err
	}
	defer func() { _ = identity.Close() }()
	if rootsOverlap(bundleDir, identityDir) {
		return nil, ErrWindowsCustody
	}
	ciphertext, err := io.ReadAll(&boundedReader{src: bundle, remaining: maxCiphertextBytes})
	if err != nil {
		return nil, err
	}
	var private [maxIdentityBytes + 1]byte
	defer clear(private[:])
	key, err := readIdentityBytes(identity, &private)
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(ciphertext) != pins.ciphertext || sha256.Sum256(key) != pins.identity {
		return nil, ErrWindowsCustody
	}
	return readX25519(bytes.NewReader(ciphertext), key, expected)
}

func (c WindowsCustody) accounts() (provisioner, daemon, custodian *windows.SID, err error) {
	provisioner, err = windows.StringToSid(c.ProvisionerSID)
	if err != nil {
		return nil, nil, nil, ErrWindowsCustody
	}
	custodian, err = windows.StringToSid(c.CustodianSID)
	if err != nil {
		return nil, nil, nil, ErrWindowsCustody
	}
	daemon, err = windows.StringToSid(c.DaemonSID)
	if err != nil || !IsWindowsNamedSID(daemon) || daemon.Equals(provisioner) || daemon.Equals(custodian) || IsWindowsSupervisorSID(daemon) {
		return nil, nil, nil, ErrWindowsCustody
	}
	return provisioner, daemon, custodian, nil
}

func IsWindowsNamedSID(sid *windows.SID) bool {
	// Exclude blanket principals such as Everyone, Authenticated Users, and
	// BUILTIN groups. The trusted deployment assigns the remaining account or
	// per-service SID; this offline check doesn't resolve group membership.
	id := sid.String()
	return strings.HasPrefix(id, "S-1-5-21-") && strings.Count(id, "-") == 7 ||
		strings.HasPrefix(id, "S-1-5-80-") && strings.Count(id, "-") == 8
}

func IsWindowsSupervisorSID(sid *windows.SID) bool {
	return sid.IsWellKnown(windows.WinLocalSystemSid) || sid.IsWellKnown(windows.WinBuiltinAdministratorsSid) ||
		sid.String() == "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464" // TrustedInstaller
}

// OpenWindowsSupervisorInput pins a deployment manifest or public trust file
// owned by the trusted supervisor. The caller must validate the content pin
// against these same opened bytes before use.
func OpenWindowsSupervisorInput(path string, supervisor, daemon *windows.SID) (*os.File, error) {
	if !IsWindowsSupervisorSID(supervisor) || !IsWindowsNamedSID(daemon) || IsWindowsSupervisorSID(daemon) {
		return nil, ErrWindowsCustody
	}
	file, _, err := openWinVaultInput(path, supervisor, daemon)
	return file, err
}

func openWinVaultInput(path string, owner, daemon *windows.SID) (*os.File, string, error) {
	parts, ok := winCustodyPath(path)
	if !ok {
		return nil, "", ErrWindowsCustody
	}
	root, volumeName, err := openWinVolumeRoot(path[:3], queryWinDOSDevice, openWinRelative)
	if err != nil {
		return nil, "", ErrWindowsCustody
	}
	return walkWinVaultInput(root, volumeName, parts, owner, daemon, openWinRelative)
}

// walkWinVaultInput consumes the root handle and returns only an opened leaf.
func walkWinVaultInput(root windows.Handle, volumeName string, parts []string, owner, daemon *windows.SID, open func(windows.Handle, string, bool) (windows.Handle, error)) (*os.File, string, error) {
	defer func() { _ = windows.CloseHandle(root) }()

	var buf [maxWinCustodyPath + 64]uint16
	canonical := winCanonicalName(root, buf[:])
	if !strings.EqualFold(canonical, volumeName) || !isWinFixedNTFSRoot(root) || !isWinVaultObject(root, true, true, owner, daemon) {
		return nil, "", ErrWindowsCustody
	}
	canonical = strings.TrimSuffix(canonical, `\`)
	parent := root
	for i, part := range parts {
		directory := i < len(parts)-1
		child, err := open(parent, part, directory)
		if err != nil {
			return nil, "", ErrWindowsCustody
		}
		name := canonical + `\` + part
		if winCanonicalName(child, buf[:]) != name || !isWinVaultObject(child, directory, i < len(parts)-2, owner, daemon) {
			_ = windows.CloseHandle(child)
			return nil, "", ErrWindowsCustody
		}
		if !directory {
			return os.NewFile(uintptr(child), "vault input"), canonical, nil
		}
		// Keep each opened parent pinned until name resolution finishes.
		defer func() { _ = windows.CloseHandle(child) }()
		parent, canonical = child, name
	}
	return nil, "", ErrWindowsCustody
}

func openWinRelative(parent windows.Handle, part string, directory bool) (windows.Handle, error) {
	name, err := windows.NewNTUnicodeString(part)
	if err != nil {
		return 0, err
	}
	attr := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: name, Attributes: windows.OBJ_DONT_REPARSE}
	attr.Length = uint32(unsafe.Sizeof(attr))
	access, share, options := uint32(windows.FILE_READ_DATA), uint32(windows.FILE_SHARE_READ), uint32(windows.FILE_NON_DIRECTORY_FILE)
	if directory {
		access, share, options = windows.FILE_TRAVERSE, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, windows.FILE_DIRECTORY_FILE
	}
	var child windows.Handle
	err = windows.NtCreateFile(&child, access|winReadMeta|windows.SYNCHRONIZE, &attr, new(windows.IO_STATUS_BLOCK), nil,
		0, share, windows.FILE_OPEN, options|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	return child, err
}

func winCustodyPath(path string) ([]string, bool) {
	if len(path) < 4 || len(path) > maxWinCustodyPath || path[1:3] != `:\` || !asciiLetter(path[0]) {
		return nil, false
	}
	parts := strings.Split(path[3:], `\`)
	if len(parts) < 2 {
		return nil, false // Managed roots cannot be the volume root.
	}
	for _, part := range parts {
		if !filepath.IsLocal(part) || strings.ContainsAny(part, `/:*?"<>|~`) || strings.TrimRight(part, " .") != part {
			return nil, false
		}
		for _, c := range part {
			if c < ' ' {
				return nil, false
			}
		}
	}
	return parts, true
}

func winCanonicalName(h windows.Handle, buf []uint16) string {
	n, err := windows.GetFinalPathNameByHandle(h, &buf[0], uint32(len(buf)), winVolumeGUID)
	if err != nil || n >= uint32(len(buf)) {
		return ""
	}
	return windows.UTF16ToString(buf[:n])
}

// The only file open uses the resolved NT device directly, not the mutable DOS
// drive mapping or a DOS volume GUID alias.
func openWinVolumeRoot(drive string, query func(string) string, open func(windows.Handle, string, bool) (windows.Handle, error)) (windows.Handle, string, error) {
	device := query(drive[:2])
	suffix, ok := strings.CutPrefix(device, `\Device\HarddiskVolume`)
	if !ok || suffix == "" || strings.IndexFunc(suffix, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return 0, "", ErrWindowsCustody
	}
	name, err := winMountedVolumeName(drive, device)
	if err != nil {
		return 0, "", err
	}
	root, err := open(0, device+`\`, true)
	return root, name, err
}

func queryWinDOSDevice(drive string) string {
	name, err := windows.UTF16PtrFromString(drive)
	if err != nil {
		return ""
	}
	var buf [512]uint16
	n, err := windows.QueryDosDevice(name, &buf[0], uint32(len(buf)))
	if err != nil {
		return ""
	}
	return singleWinDOSMapping(buf[:n])
}

func singleWinDOSMapping(buf []uint16) string {
	// QueryDosDevice returns the current target followed by any prior targets,
	// then an extra NUL. Refuse stacked/ambiguous mappings.
	end := slices.Index(buf, 0)
	if end <= 0 || end != len(buf)-2 || buf[end+1] != 0 {
		return ""
	}
	return windows.UTF16ToString(buf[:end])
}

// Confirm that Mount Manager associates the requested drive root with the same
// device. Query only locally enumerated volume GUIDs, never the input pathname.
func winMountedVolumeName(drive, device string) (string, error) {
	var buf [64]uint16
	find, err := windows.FindFirstVolume(&buf[0], uint32(len(buf)))
	if err != nil {
		return "", ErrWindowsCustody
	}
	defer func() { _ = windows.FindVolumeClose(find) }()
	var result string
	for {
		name := windows.UTF16ToString(buf[:])
		alias, ok := strings.CutPrefix(name, `\\?\Volume{`)
		if !ok || !strings.HasSuffix(alias, `}\`) {
			return "", ErrWindowsCustody
		}
		if strings.EqualFold(queryWinDOSDevice(name[4:len(name)-1]), device) {
			found, err := winVolumeHasDrive(&buf[0], drive)
			if err != nil || (found && result != "") {
				return "", ErrWindowsCustody
			}
			if found {
				result = name
			}
		}
		err := windows.FindNextVolume(find, &buf[0], uint32(len(buf)))
		if err == windows.ERROR_NO_MORE_FILES {
			break
		}
		if err != nil {
			return "", ErrWindowsCustody
		}
	}
	if result == "" {
		return "", ErrWindowsCustody
	}
	return result, nil
}

func winVolumeHasDrive(volume *uint16, drive string) (bool, error) {
	var inline [256]uint16
	buf := inline[:]
	var n uint32
	err := windows.GetVolumePathNamesForVolumeName(volume, &buf[0], uint32(len(buf)), &n)
	if err == windows.ERROR_MORE_DATA && n > uint32(len(buf)) && n <= 32768 {
		buf = make([]uint16, n)
		err = windows.GetVolumePathNamesForVolumeName(volume, &buf[0], uint32(len(buf)), &n)
	}
	if err != nil {
		return false, err
	}
	for paths := buf[:n]; len(paths) > 0 && paths[0] != 0; {
		end := slices.Index(paths, 0)
		if end < 0 {
			return false, ErrWindowsCustody
		}
		if strings.EqualFold(windows.UTF16ToString(paths[:end]), drive) {
			return true, nil
		}
		paths = paths[end+1:]
	}
	return false, nil
}

func isWinFixedNTFSRoot(h windows.Handle) bool {
	// Query the pinned handle for FILE_FS_DEVICE_INFORMATION. GetDriveType
	// would resolve a DOS name again, even if given a volume GUID spelling.
	const (
		fileFsDeviceInformation = 4
		fileDeviceDisk          = 7
		fileRemovableMedia      = 0x01
		fileRemoteDevice        = 0x10
	)
	var info struct{ DeviceType, Characteristics uint32 }
	var status windows.IO_STATUS_BLOCK
	result, _, _ := ntQueryVolumeInformationFile.Call(uintptr(h), uintptr(unsafe.Pointer(&status)),
		uintptr(unsafe.Pointer(&info)), unsafe.Sizeof(info), fileFsDeviceInformation)
	if windows.NTStatus(result) != windows.STATUS_SUCCESS || info.DeviceType != fileDeviceDisk ||
		info.Characteristics&(fileRemovableMedia|fileRemoteDevice) != 0 {
		return false
	}
	var fs [32]uint16
	return windows.GetVolumeInformationByHandle(h, nil, 0, nil, nil, nil, &fs[0], uint32(len(fs))) == nil && windows.UTF16ToString(fs[:]) == "NTFS"
}

func isWinVaultObject(h windows.Handle, directory, ancestor bool, owner, daemon *windows.SID) bool {
	if kind, err := windows.GetFileType(h); err != nil || kind != windows.FILE_TYPE_DISK {
		return false
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil ||
		(info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0) != directory ||
		info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DEVICE) != 0 ||
		(!directory && info.NumberOfLinks != 1) {
		return false
	}
	sd, err := windows.GetSecurityInfo(h, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return false
	}
	actualOwner, _, err := sd.Owner()
	if err != nil || actualOwner == nil || !owner.Equals(actualOwner) && (!ancestor || !IsWindowsSupervisorSID(actualOwner)) {
		return false
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil {
		return false
	}
	for index := uint32(0); index < uint32(acl.AceCount); index++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(acl, index, &ace); err != nil {
			return false
		}
		switch ace.Header.AceType {
		case windows.ACCESS_DENIED_ACE_TYPE:
			continue
		case windows.ACCESS_ALLOWED_ACE_TYPE:
			if ace.Header.AceFlags&windows.INHERIT_ONLY_ACE != 0 {
				continue // Descendant handles are checked independently.
			}
			sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
			if owner.Equals(sid) || IsWindowsSupervisorSID(sid) {
				continue
			}
			allowed := windows.ACCESS_MASK(0)
			if daemon.Equals(sid) || ancestor {
				allowed = winReadOnly
			}
			if ancestor {
				// Existing children cannot be replaced by adding unrelated siblings.
				// Delete-child, delete, write-attributes, WRITE_DAC and WRITE_OWNER
				// are not allowed, even on an earlier ancestor and even if inherited.
				allowed |= windows.FILE_WRITE_DATA | windows.FILE_APPEND_DATA
			}
			if ace.Mask & ^allowed != 0 {
				return false
			}
		default:
			return false // No conditional, object-specific, or unknown DACL forms.
		}
	}
	return true
}

func rootsOverlap(a, b string) bool {
	a, b = strings.ToLower(a)+`\`, strings.ToLower(b)+`\`
	return strings.HasPrefix(a, b) || strings.HasPrefix(b, a)
}
