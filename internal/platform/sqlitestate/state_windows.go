package sqlitestate

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

func hold(path string) (io.Closer, error) {
	if strings.HasPrefix(path, `\\`) || strings.Contains(path[len(filepath.VolumeName(path)):], ":") {
		return nil, errState
	}
	u, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, errState
	}
	owner := u.User.Sid
	p, err := windows.UTF16PtrFromString(path)
	if err != nil || os.MkdirAll(filepath.Dir(path), 0700) != nil {
		return nil, errState
	}
	// os.Mkdir's mode does not create a private Windows ACL. Give the
	// service account and host administrators inheritable access explicitly.
	sd, err := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;" + owner.String() + ")")
	if err != nil {
		return nil, errState
	}
	attrs := windows.SecurityAttributes{Length: uint32(unsafe.Sizeof(windows.SecurityAttributes{})), SecurityDescriptor: sd}
	if err := windows.CreateDirectory(p, &attrs); err != nil && !errors.Is(err, windows.ERROR_ALREADY_EXISTS) {
		return nil, errState
	}
	// Pin the directory against replacement without blocking SQLite's
	// publication of a new database by hard link.
	h, err := windows.CreateFile(p, windows.FILE_READ_ATTRIBUTES|windows.READ_CONTROL,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return nil, errState
	}
	dir := os.NewFile(uintptr(h), path)
	if !safeObject(h, owner, true) {
		_ = dir.Close()
		return nil, errState
	}
	lockPath := filepath.Join(path, ".agent-board-writer.lock")
	lockName, err := windows.UTF16PtrFromString(lockPath)
	if err != nil {
		_ = dir.Close()
		return nil, errState
	}
	// Open the same stable file for every writer; deny write/delete sharing
	// until our handle closes. Never truncate or unlink it on release.
	lock, err := windows.CreateFile(lockName, windows.GENERIC_READ|windows.GENERIC_WRITE, windows.FILE_SHARE_READ,
		nil, windows.OPEN_ALWAYS, windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		_ = dir.Close()
		return nil, errState
	}
	guard := directoryLock{dir, os.NewFile(uintptr(lock), lockPath)}
	if !safeObject(lock, owner, false) || !safeLeaves(path, owner) {
		_ = guard.Close()
		return nil, errState
	}
	return guard, nil
}

type directoryLock struct{ dir, lock *os.File }

func (g directoryLock) Close() error {
	return errors.Join(g.lock.Close(), g.dir.Close())
}

func safeLeaves(path string, owner *windows.SID) bool {
	entries, err := os.ReadDir(path)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		p, err := windows.UTF16PtrFromString(filepath.Join(path, entry.Name()))
		if err != nil {
			return false
		}
		h, err := windows.CreateFile(p, windows.FILE_READ_ATTRIBUTES|windows.READ_CONTROL, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
			nil, windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
		if err != nil {
			return false
		}
		safe := safeObject(h, owner, false)
		_ = windows.CloseHandle(h)
		if !safe {
			return false
		}
	}
	return true
}

func safeObject(h windows.Handle, owner *windows.SID, directory bool) bool {
	var info windows.ByHandleFileInformation
	if windows.GetFileInformationByHandle(h, &info) != nil || info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DEVICE) != 0 ||
		(info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0) != directory || !directory && info.NumberOfLinks != 1 {
		return false
	}
	sd, err := windows.GetSecurityInfo(h, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return false
	}
	trusted := func(sid *windows.SID) bool {
		return sid != nil && (sid.Equals(owner) || sid.IsWellKnown(windows.WinLocalSystemSid) || sid.IsWellKnown(windows.WinBuiltinAdministratorsSid))
	}
	actual, _, err := sd.Owner()
	if err != nil || !trusted(actual) {
		return false
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil {
		return false
	}
	for idx := uint32(0); idx < uint32(acl.AceCount); idx++ {
		var ace *windows.ACCESS_ALLOWED_ACE
		if windows.GetAce(acl, idx, &ace) != nil {
			return false
		}
		switch ace.Header.AceType {
		case windows.ACCESS_DENIED_ACE_TYPE:
		case windows.ACCESS_ALLOWED_ACE_TYPE:
			sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
			if !trusted(sid) && (!sid.IsWellKnown(windows.WinCreatorOwnerSid) || ace.Header.AceFlags&windows.INHERIT_ONLY_ACE == 0) {
				return false
			}
		default:
			return false
		}
	}
	return true
}
