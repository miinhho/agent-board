package app

import (
	"strings"
	"unsafe"

	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/windows"
)

const nativeWindowsSoftware = `\Registry\Machine\SOFTWARE`

var (
	bootstrapNTDLL       = windows.NewLazySystemDLL("ntdll.dll")
	bootstrapNtOpenKeyEx = bootstrapNTDLL.NewProc("NtOpenKeyEx")
	bootstrapNtQueryKey  = bootstrapNTDLL.NewProc("NtQueryKey")
)

func currentWindowsBootstrapDaemon() (*windows.SID, error) {
	// The caller keeps this OS thread pinned through custody verification.
	var thread windows.Token
	err := windows.OpenThreadToken(windows.CurrentThread(), windows.TOKEN_QUERY, true, &thread)
	if err == nil {
		_ = thread.Close()
	}
	if err != windows.ERROR_NO_TOKEN {
		return nil, errBootstrapCustody
	}
	token := windows.GetCurrentProcessToken()
	user, err := token.GetTokenUser()
	if err != nil || !vault.IsWindowsNamedSID(user.User.Sid) || vault.IsWindowsSupervisorSID(user.User.Sid) {
		return nil, errBootstrapCustody
	}
	groups, err := token.GetTokenGroups()
	if err != nil {
		return nil, errBootstrapCustody
	}
	for _, group := range groups.AllGroups() {
		// A split administrator token is not the dedicated daemon account.
		if vault.IsWindowsSupervisorSID(group.Sid) {
			return nil, errBootstrapCustody
		}
	}
	return user.User.Sid, nil
}

func readActiveWindowsEnrollment(daemon *windows.SID) ([]byte, *windows.SID, error) {
	var parent windows.Handle
	var supervisor *windows.SID
	var full string
	components := [...]string{nativeWindowsSoftware, "AgentBoard", "Bootstrap", daemon.String()}
	for i, component := range components {
		leaf := i == len(components)-1
		rights := uint32(windows.READ_CONTROL | windows.KEY_ENUMERATE_SUB_KEYS)
		if leaf {
			rights = windows.READ_CONTROL | windows.KEY_QUERY_VALUE
		}
		key, err := openWindowsEnrollmentKey(parent, component, rights)
		if err != nil {
			return nil, nil, err
		}
		defer func() { _ = windows.RegCloseKey(key) }()
		if i == 0 {
			full = component
		} else {
			full += `\` + component
		}
		supervisor, err = checkedWindowsEnrollmentKey(key, full, daemon, leaf)
		if err != nil {
			return nil, nil, err
		}
		parent = key
	}
	raw, err := readWindowsEnrollmentValue(parent, "Active")
	return raw, supervisor, err
}

func openWindowsEnrollmentKey(parent windows.Handle, name string, rights uint32) (windows.Handle, error) {
	objectName, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return 0, errBootstrapCustody
	}
	attrs := windows.OBJECT_ATTRIBUTES{
		RootDirectory: parent, ObjectName: objectName,
		Attributes: windows.OBJ_CASE_INSENSITIVE | windows.OBJ_DONT_REPARSE,
	}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	var key windows.Handle
	status, _, _ := bootstrapNtOpenKeyEx.Call(uintptr(unsafe.Pointer(&key)),
		uintptr(rights|windows.KEY_WOW64_64KEY), uintptr(unsafe.Pointer(&attrs)), 0)
	if windows.NTStatus(status) != windows.STATUS_SUCCESS {
		return 0, errBootstrapCustody
	}
	return key, nil
}

func checkedWindowsEnrollmentKey(key windows.Handle, expected string, daemon *windows.SID, private bool) (*windows.SID, error) {
	const keyNameInformation = 3
	var result struct {
		Length uint32
		Name   [512]uint16
	}
	var used uint32
	status, _, _ := bootstrapNtQueryKey.Call(uintptr(key), keyNameInformation,
		uintptr(unsafe.Pointer(&result)), unsafe.Sizeof(result), uintptr(unsafe.Pointer(&used)))
	if windows.NTStatus(status) != windows.STATUS_SUCCESS || result.Length == 0 || result.Length%2 != 0 ||
		result.Length > uint32(len(result.Name))*2 || result.Length+4 != used ||
		!strings.EqualFold(windows.UTF16ToString(result.Name[:result.Length/2]), expected) {
		return nil, errBootstrapCustody
	}
	sd, err := windows.GetSecurityInfo(key, windows.SE_REGISTRY_KEY,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return nil, errBootstrapCustody
	}
	return windowsEnrollmentKeyOwner(sd, daemon, private)
}

func windowsEnrollmentKeyOwner(sd *windows.SECURITY_DESCRIPTOR, daemon *windows.SID, private bool) (*windows.SID, error) {
	owner, _, err := sd.Owner()
	if err != nil || owner == nil || !vault.IsWindowsSupervisorSID(owner) {
		return nil, errBootstrapCustody
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil {
		return nil, errBootstrapCustody
	}
	for i := range uint32(acl.AceCount) {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(acl, i, &ace); err != nil {
			return nil, errBootstrapCustody
		}
		switch ace.Header.AceType {
		case windows.ACCESS_DENIED_ACE_TYPE:
			continue
		case windows.ACCESS_ALLOWED_ACE_TYPE:
			if ace.Header.AceFlags&windows.INHERIT_ONLY_ACE != 0 {
				continue // Each opened descendant is checked with its own DACL.
			}
			sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
			if vault.IsWindowsSupervisorSID(sid) {
				continue
			}
			// CREATOR OWNER is an inheritance template, not a token principal.
			// The machine SOFTWARE key carries it; each descendant's effective
			// owner and DACL are still checked before reading any value.
			if !private && sid.IsWellKnown(windows.WinCreatorOwnerSid) && ace.Header.AceFlags&windows.CONTAINER_INHERIT_ACE != 0 {
				continue
			}
			var allowed windows.ACCESS_MASK
			if !private || daemon.Equals(sid) {
				allowed = windows.KEY_READ | windows.GENERIC_READ
			}
			if ace.Mask & ^allowed != 0 {
				return nil, errBootstrapCustody
			}
		default:
			return nil, errBootstrapCustody
		}
	}
	return owner, nil
}

func readWindowsEnrollmentValue(key windows.Handle, name string) ([]byte, error) {
	value, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return nil, errBootstrapCustody
	}
	data := make([]byte, maxWindowsEnrollmentBytes)
	size, kind := uint32(len(data)), uint32(0)
	if err := windows.RegQueryValueEx(key, value, nil, &kind, &data[0], &size); err != nil ||
		kind != windows.REG_BINARY || size == 0 || size > uint32(len(data)) {
		clear(data)
		return nil, errBootstrapCustody
	}
	return data[:size], nil
}
