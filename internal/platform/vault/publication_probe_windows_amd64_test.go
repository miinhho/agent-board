//go:build windows_ntfs_publication_probe

package vault

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	probeCandidate = "record.bin"
	probeControl   = "control.bin"
	probeNewBytes  = "ntfs mechanism candidate\n"
	probeOldBytes  = "ntfs mechanism control\n"
	probeAddFile   = 0x0002 // FILE_ADD_FILE on a directory (FILE_WRITE_DATA on a file).
)

func TestNTFSPublicationMechanismActor(t *testing.T) {
	args := os.Args[1:]
	if len(args) != 6 || args[1] != "--" ||
		(args[2] != "publish" && args[2] != "observe") ||
		(args[2] == "publish" && args[5] != "none") {
		probeFail(t, "invocation", nil)
	}
	parts, ok := winCustodyPath(args[3])
	if !ok || len(parts) != 2 || !strings.HasPrefix(parts[0], "ABNP-") || len(parts[0]) != 37 ||
		(parts[1] != "file" && parts[1] != "directory") {
		probeFail(t, "fixture-path", nil)
	}
	if _, err := hex.DecodeString(parts[0][5:]); err != nil {
		probeFail(t, "fixture-path", err)
	}
	if args[2] == "observe" {
		if expected, err := hex.DecodeString(args[5]); err != nil || len(expected) != sha256.Size {
			probeFail(t, "invocation", err)
		}
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	actor := probeToken(t, args[4])
	root, volumeName, err := openWinVolumeRoot(args[3][:3], queryWinDOSDevice, openWinRelative)
	if err != nil {
		probeFail(t, "volume-open", err)
	}
	defer probeClose(t, root, "volume-close")
	if !isWinFixedNTFSRoot(root) || !isWinVaultObject(root, true, true, actor, actor) || !strings.EqualFold(probeName(root), volumeName) {
		probeFail(t, "volume-custody", nil)
	}
	rootName := strings.TrimSuffix(volumeName, `\`)
	top := probeOpen(t, root, parts[0], "fixture-root-open", windows.FILE_TRAVERSE, true, nil)
	defer probeClose(t, top, "fixture-root-close")
	probeInspect(t, top, rootName+`\`+parts[0], true, true, actor, "fixture-root-custody")
	arm := probeOpen(t, top, parts[1], "arm-open", windows.FILE_TRAVERSE, true, nil)
	defer probeClose(t, arm, "arm-close")
	armName := probeName(top) + `\` + parts[1]
	armInfo := probeInspect(t, arm, armName, true, true, actor, "arm-custody")
	var protection *windows.SECURITY_DESCRIPTOR
	if args[2] == "publish" {
		protection, err = windows.SecurityDescriptorFromString("O:" + actor.String() + "D:P(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;" + actor.String() + ")")
		if err != nil {
			probeFail(t, "creation-descriptor", err)
		}
	}
	source := probeOpen(t, arm, "source", "source-open", windows.FILE_TRAVERSE, true, protection)
	defer probeClose(t, source, "source-close")
	target := probeOpen(t, arm, "target", "target-open", windows.FILE_TRAVERSE, true, protection)
	defer probeClose(t, target, "target-close")
	sourceName, targetName := armName+`\source`, armName+`\target`
	sourceInfo := probeInspect(t, source, sourceName, true, false, actor, "source-custody")
	targetInfo := probeInspect(t, target, targetName, true, false, actor, "target-custody")
	if sourceInfo.volume != armInfo.volume || targetInfo.volume != armInfo.volume || sourceInfo.id == targetInfo.id {
		probeFail(t, "directory-lineage", nil)
	}

	record := func(candidate, control probeObject) string {
		if candidate.volume != armInfo.volume || control.volume != armInfo.volume || candidate.id == control.id {
			probeFail(t, "leaf-lineage", nil)
		}
		digest := sha256.New()
		var volume [8]byte
		for _, obj := range []probeObject{armInfo, sourceInfo, targetInfo, candidate, control} {
			binary.LittleEndian.PutUint64(volume[:], obj.volume)
			digest.Write(volume[:])
			digest.Write(obj.id[:])
			digest.Write(obj.descriptor[:])
		}
		return hex.EncodeToString(digest.Sum(nil))
	}
	if args[2] == "observe" {
		probeAbsent(t, source, probeCandidate, "fresh-source")
		candidate := probeReadLeaf(t, target, targetName, probeCandidate, probeNewBytes, actor)
		control := probeReadLeaf(t, target, targetName, probeControl, probeOldBytes, actor)
		if record(candidate, control) != args[5] {
			probeFail(t, "fresh-lineage", nil)
		}
		probeStep("fresh-readback", 0)
		return
	}

	control := probeWriteLeaf(t, target, targetName, probeControl, probeOldBytes, actor, protection)
	candidate := probeOpen(t, source, probeCandidate, "candidate-create", windows.FILE_GENERIC_READ|windows.FILE_GENERIC_WRITE|windows.DELETE, false, protection)
	defer probeClose(t, candidate, "candidate-close")
	probeWriteBytes(t, candidate, probeNewBytes)
	before := probeInspect(t, candidate, sourceName+`\`+probeCandidate, false, false, actor, "candidate-custody")
	probeStep("file-flush", 0)
	if err := probeRename(candidate, target, probeControl); !errors.Is(err, windows.STATUS_OBJECT_NAME_COLLISION) {
		probeFail(t, "no-replace", err)
	}
	if probeInspect(t, candidate, sourceName+`\`+probeCandidate, false, false, actor, "collision-source") != before ||
		probeReadLeaf(t, target, targetName, probeControl, probeOldBytes, actor) != control {
		probeFail(t, "collision-lineage", nil)
	}
	probeStep("no-replace", uint32(windows.STATUS_OBJECT_NAME_COLLISION))

	var barrier []probeDirectoryFlush
	if parts[1] == "directory" {
		barrier = []probeDirectoryFlush{
			probePinFlushDirectory(t, arm, "source", sourceName, sourceInfo, actor),
			probePinFlushDirectory(t, arm, "target", targetName, targetInfo, actor),
		}
		for _, slot := range barrier {
			if slot.handle != 0 {
				defer probeClose(t, slot.handle, slot.label+"-flush-close")
			}
		}
	}
	if err := probeRename(candidate, target, probeCandidate); err != nil {
		probeFail(t, "relative-rename", err)
	}
	probeStep("relative-rename", 0)
	for _, slot := range barrier {
		if slot.handle == 0 {
			break
		}
		if !slot.flush() {
			break
		}
	}
	after := probeInspect(t, candidate, targetName+`\`+probeCandidate, false, false, actor, "held-target")
	if before != after {
		probeFail(t, "held-lineage", nil)
	}
	probeStep("held-readback", 0)
	// Only the controller receives this synthetic fingerprint. The gate reports phase/status only.
	fmt.Println("NTFS-WITNESS", record(after, control))
}

func probeStep(stage string, code uint32) { fmt.Printf("NTFS-PROBE %s %08x\n", stage, code) }

func probeFail(t *testing.T, stage string, err error) {
	t.Helper()
	probeStep("failure-"+stage, probeError(err))
	t.Fatal("NTFS mechanism observation failed")
}

func probeError(err error) uint32 {
	if status, ok := errors.AsType[windows.NTStatus](err); ok {
		return uint32(status)
	}
	if code, ok := errors.AsType[windows.Errno](err); ok {
		return uint32(code)
	}
	return 0xffffffff
}

func probeToken(t *testing.T, expected string) *windows.SID {
	t.Helper()
	var thread windows.Token
	err := windows.OpenThreadToken(windows.CurrentThread(), windows.TOKEN_QUERY, true, &thread)
	if err == nil {
		_ = thread.Close()
	}
	if !errors.Is(err, windows.ERROR_NO_TOKEN) {
		probeFail(t, "thread-token", err)
	}
	token := windows.GetCurrentProcessToken()
	user, err := token.GetTokenUser()
	if err != nil || user.User.Sid.String() != expected || token.IsElevated() {
		probeFail(t, "process-token", err)
	}
	var info struct {
		count uint32
		items [64]windows.LUIDAndAttributes
	}
	var returned uint32
	if err := windows.GetTokenInformation(token, windows.TokenPrivileges, (*byte)(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)), &returned); err != nil ||
		info.count > uint32(len(info.items)) || returned < 4+info.count*uint32(unsafe.Sizeof(info.items[0])) {
		probeFail(t, "token-privileges", err)
	}
	for _, name := range []string{"SeBackupPrivilege", "SeRestorePrivilege", "SeTakeOwnershipPrivilege"} {
		var id windows.LUID
		if err := windows.LookupPrivilegeValue(nil, windows.StringToUTF16Ptr(name), &id); err != nil {
			probeFail(t, "privilege-name", err)
		}
		for _, entry := range info.items[:info.count] {
			if entry.Luid == id && entry.Attributes&windows.SE_PRIVILEGE_ENABLED != 0 {
				probeFail(t, "privileged-token", nil)
			}
		}
	}
	probeStep("nonadmin-token", 0)
	return user.User.Sid
}

func probeName(handle windows.Handle) string {
	var buf [maxWinCustodyPath + 64]uint16
	return winCanonicalName(handle, buf[:])
}

func probeOpen(t *testing.T, parent windows.Handle, name, stage string, access uint32, dir bool, sd *windows.SECURITY_DESCRIPTOR) windows.Handle {
	t.Helper()
	handle, err := probeOpenRelative(parent, name, access, dir, sd)
	if err != nil {
		probeFail(t, stage, err)
	}
	return handle
}

func probeOpenRelative(parent windows.Handle, name string, access uint32, dir bool, sd *windows.SECURITY_DESCRIPTOR) (windows.Handle, error) {
	part, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return 0, err
	}
	attr := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: part, Attributes: windows.OBJ_DONT_REPARSE, SecurityDescriptor: sd}
	attr.Length = uint32(unsafe.Sizeof(attr))
	options, share := uint32(windows.FILE_NON_DIRECTORY_FILE), uint32(windows.FILE_SHARE_READ)
	if dir {
		options, share = windows.FILE_DIRECTORY_FILE, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE
	}
	disposition := uint32(windows.FILE_OPEN)
	if sd != nil {
		disposition = windows.FILE_CREATE
	}
	var result windows.Handle
	err = windows.NtCreateFile(&result, access|winReadMeta|windows.SYNCHRONIZE, &attr, new(windows.IO_STATUS_BLOCK), nil, 0,
		share, disposition, options|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	return result, err
}

func probeClose(t *testing.T, handle windows.Handle, stage string) {
	t.Helper()
	if err := windows.CloseHandle(handle); err != nil {
		probeFail(t, stage, err)
	}
}

type probeObject struct {
	volume     uint64
	id         [16]byte
	descriptor [sha256.Size]byte
}

func probeInspect(t *testing.T, handle windows.Handle, name string, dir, ancestor bool, actor *windows.SID, stage string) probeObject {
	t.Helper()
	if probeName(handle) != name || !isWinVaultObject(handle, dir, ancestor, actor, actor) {
		probeFail(t, stage, nil)
	}
	var id struct {
		volume uint64
		file   [16]byte
	}
	if err := windows.GetFileInformationByHandleEx(handle, windows.FileIdInfo, (*byte)(unsafe.Pointer(&id)), uint32(unsafe.Sizeof(id))); err != nil || id.file == ([16]byte{}) {
		probeFail(t, stage, err)
	}
	sd, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		probeFail(t, stage, err)
	}
	flags, _, err := sd.Control()
	text := sd.String()
	if err != nil || flags&windows.SE_DACL_PROTECTED == 0 || text == "" {
		probeFail(t, stage, err)
	}
	if !dir {
		var stream [256]byte // FILE_STREAM_INFO, then the UTF-16 name.
		if err := windows.GetFileInformationByHandleEx(handle, windows.FileStreamInfo, &stream[0], uint32(len(stream))); err != nil ||
			binary.LittleEndian.Uint32(stream[:4]) != 0 || binary.LittleEndian.Uint32(stream[4:8]) != 14 ||
			string(stream[24:38]) != ":\x00:\x00$\x00D\x00A\x00T\x00A\x00" {
			probeFail(t, "stream-custody", err)
		}
	}
	return probeObject{id.volume, id.file, sha256.Sum256([]byte(text))}
}

func probeWriteLeaf(t *testing.T, parent windows.Handle, path, name, content string, actor *windows.SID, sd *windows.SECURITY_DESCRIPTOR) probeObject {
	t.Helper()
	file := probeOpen(t, parent, name, "control-create", windows.FILE_GENERIC_READ|windows.FILE_GENERIC_WRITE, false, sd)
	defer probeClose(t, file, "control-close")
	probeWriteBytes(t, file, content)
	return probeInspect(t, file, path+`\`+name, false, false, actor, "control-custody")
}

func probeWriteBytes(t *testing.T, file windows.Handle, content string) {
	t.Helper()
	var count uint32
	if err := windows.WriteFile(file, []byte(content), &count, nil); err != nil || count != uint32(len(content)) {
		probeFail(t, "file-write", err)
	}
	if err := windows.FlushFileBuffers(file); err != nil {
		probeFail(t, "file-flush", err)
	}
}

func probeReadLeaf(t *testing.T, parent windows.Handle, path, name, content string, actor *windows.SID) probeObject {
	t.Helper()
	file := probeOpen(t, parent, name, "readback-open", windows.FILE_READ_DATA, false, nil)
	defer probeClose(t, file, "readback-close")
	result := probeInspect(t, file, path+`\`+name, false, false, actor, "readback-custody")
	var data [64]byte
	var count uint32
	if err := windows.ReadFile(file, data[:], &count, nil); err != nil || count != uint32(len(content)) || string(data[:count]) != content {
		probeFail(t, "readback-content", err)
	}
	return result
}

func probeAbsent(t *testing.T, parent windows.Handle, name, stage string) {
	t.Helper()
	file, err := probeOpenRelative(parent, name, windows.FILE_READ_DATA, false, nil)
	if err == nil {
		probeClose(t, file, stage+"-close")
	}
	if !errors.Is(err, windows.STATUS_OBJECT_NAME_NOT_FOUND) {
		probeFail(t, stage, err)
	}
}

func probeRename(file, target windows.Handle, name string) error {
	var request struct {
		replace uint32
		root    windows.Handle
		length  uint32
		name    [16]uint16
	}
	request.root = target
	encoded := windows.StringToUTF16(name)
	copy(request.name[:], encoded)
	request.length = uint32(len(encoded)-1) * 2
	ios := windows.IO_STATUS_BLOCK{Status: windows.STATUS_UNSUCCESSFUL}
	if err := windows.NtSetInformationFile(file, &ios, (*byte)(unsafe.Pointer(&request)), uint32(unsafe.Offsetof(request.name))+request.length, windows.FileRenameInformation); err != nil {
		return err
	}
	if ios.Status != windows.STATUS_SUCCESS {
		return ios.Status
	}
	return nil
}

type probeDirectoryFlush struct {
	handle windows.Handle
	label  string
}

func probePinFlushDirectory(t *testing.T, arm windows.Handle, name, path string, expected probeObject, actor *windows.SID) probeDirectoryFlush {
	t.Helper()
	handle, err := probeOpenRelative(arm, name, windows.FILE_TRAVERSE|probeAddFile, true, nil)
	if err != nil {
		probeStep(name+"-flush-open", probeError(err))
		return probeDirectoryFlush{label: name}
	}
	if probeInspect(t, handle, path, true, false, actor, name+"-flush-pin") != expected {
		_ = windows.CloseHandle(handle)
		probeFail(t, name+"-flush-lineage", nil)
	}
	probeStep(name+"-flush-open", 0)
	return probeDirectoryFlush{handle, name}
}

func (slot probeDirectoryFlush) flush() bool {
	call := windows.NewLazySystemDLL("ntdll.dll").NewProc("NtFlushBuffersFileEx")
	if err := call.Find(); err != nil {
		probeStep(slot.label+"-flush-api", probeError(err))
		return false
	}
	ios := windows.IO_STATUS_BLOCK{Status: windows.STATUS_UNSUCCESSFUL}
	status, _, _ := call.Call(uintptr(slot.handle), 0, 0, 0, uintptr(unsafe.Pointer(&ios)))
	probeStep(slot.label+"-flush-return", uint32(status))
	if windows.NTStatus(status) != windows.STATUS_SUCCESS {
		return false
	}
	probeStep(slot.label+"-flush-completion", uint32(ios.Status))
	return ios.Status == windows.STATUS_SUCCESS
}
