//go:build windows_custody_diagnostic

package vault

import (
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"unsafe"

	"golang.org/x/sys/windows"
)

type winCustodyWitness struct {
	phase, detail, ace string
	depth              int
	mask               windows.ACCESS_MASK
}

func TestHostedWindowsCustodyWitness(t *testing.T) {
	primary := windows.GetCurrentProcessToken()
	primaryUser, err := primary.GetTokenUser()
	if err != nil {
		t.Fatal("could not classify primary token")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal("could not locate test home")
	}
	temp := os.TempDir()
	system := filepath.VolumeName(os.Getenv("SystemRoot")) + `\`
	for _, location := range []struct{ tag, path string }{
		{"home", home}, {"temp", temp}, {"system-root", system},
	} {
		t.Run(location.tag, func(t *testing.T) {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			effective := primary
			var thread windows.Token
			threadErr := windows.OpenThreadToken(windows.CurrentThread(), windows.TOKEN_QUERY, true, &thread)
			if threadErr == nil {
				effective = thread
				defer func() { _ = thread.Close() }()
			} else if !errors.Is(threadErr, windows.ERROR_NO_TOKEN) {
				t.Fatal("could not classify effective token")
			}
			effectiveUser, err := effective.GetTokenUser()
			if err != nil {
				t.Fatal("could not classify effective token user")
			}
			t.Logf("AB_CUSTODY_WITNESS base=%s phase=token elevated=%t thread_token=%t same_user=%t", location.tag,
				effective.IsElevated(), threadErr == nil, effectiveUser.User.Sid.Equals(primaryUser.User.Sid))
			volume := filepath.VolumeName(location.path)
			t.Logf("AB_CUSTODY_WITNESS base=%s phase=layout home_volume=%t temp_volume=%t system_volume=%t", location.tag,
				strings.EqualFold(volume, filepath.VolumeName(home)), strings.EqualFold(volume, filepath.VolumeName(temp)),
				strings.EqualFold(volume, filepath.VolumeName(system)))
			fixture, stage, err := setupWinWitnessFixture(t, location.path)
			if err != nil {
				t.Logf("AB_CUSTODY_WITNESS base=%s phase=setup state=refused stage=%s outcome=%s", location.tag, stage, winWitnessSetupOutcome(err))
				return
			}
			t.Logf("AB_CUSTODY_WITNESS base=%s phase=setup state=ready", location.tag)
			provisioner, daemon, custodian, err := fixture.custody.accounts()
			if err != nil {
				t.Logf("AB_CUSTODY_WITNESS base=%s phase=accounts state=refused", location.tag)
				t.Fatal("fixture did not supply a usable custody tuple")
			}
			t.Logf("AB_CUSTODY_WITNESS base=%s phase=accounts state=ready owner_effective=%t owner_trusted=%t", location.tag,
				provisioner.Equals(effectiveUser.User.Sid), IsWindowsSupervisorSID(provisioner))
			_, err = ReadWindowsLocalX25519(fixture.bundle, fixture.key, fixture.custody, fixture.pins, binding())
			state := "accepted"
			if errors.Is(err, ErrWindowsCustody) {
				state = "custody-refused"
			} else if err != nil {
				state = "codec-refused"
			}
			t.Logf("AB_CUSTODY_WITNESS base=%s phase=reader state=%s", location.tag, state)
			cipherRoot, cipherOK := logWinFixtureLeaf(t, location.tag, "cipher", fixture.bundle, provisioner, daemon, fixture.pins.ciphertext, maxCiphertextBytes)
			identityRoot, identityOK := logWinFixtureLeaf(t, location.tag, "identity", fixture.key, custodian, daemon, fixture.pins.identity, maxIdentityBytes)
			if cipherOK && identityOK {
				t.Logf("AB_CUSTODY_WITNESS base=%s phase=managed-roots distinct=%t", location.tag, !rootsOverlap(cipherRoot, identityRoot))
			}
		})
	}
}

// Keep the original fixture's directory layout, owner policy, DACL and
// encrypted bytes recipe, but surface the setup operation that couldn't finish.
func setupWinWitnessFixture(t *testing.T, base string) (winVaultFixture, string, error) {
	t.Helper()
	if !filepath.IsAbs(base) {
		return winVaultFixture{}, "base", windows.ERROR_INVALID_NAME
	}
	root, err := os.MkdirTemp(base, "agent-board-vault-test-")
	if err != nil {
		return winVaultFixture{}, "root-create", err
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	sd, err := windows.GetNamedSecurityInfo(root, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	if err != nil {
		return winVaultFixture{}, "owner-descriptor", err
	}
	sid, _, err := sd.Owner()
	if err != nil {
		return winVaultFixture{}, "owner-read", err
	}
	if sid == nil {
		return winVaultFixture{}, "owner-read", windows.ERROR_INVALID_OWNER
	}
	owner := sid.String()
	protection, err := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;" + owner + ")(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FRFX;;;" + fixtureDaemon + ")")
	if err != nil {
		return winVaultFixture{}, "acl-descriptor", err
	}
	acl, _, err := protection.DACL()
	if err != nil {
		return winVaultFixture{}, "acl-read", err
	}
	protect := func(path string) error {
		return windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil)
	}
	if err := protect(root); err != nil {
		return winVaultFixture{}, "root-acl", err
	}
	for _, dir := range []struct{ path, stage string }{{"outer", "ancestor"}, {`outer\bundle`, "cipher-root"}, {"identity", "identity-root"}} {
		path := filepath.Join(root, dir.path)
		if err := os.Mkdir(path, 0700); err != nil {
			return winVaultFixture{}, dir.stage + "-create", err
		}
		if err := protect(path); err != nil {
			return winVaultFixture{}, dir.stage + "-acl", err
		}
	}
	identity := newIdentity(t)
	ciphertext := encryptFixture(t, []byte(validJSON), identity.Recipient())
	key := []byte(identity.String())
	defer clear(key)
	fixture := winVaultFixture{
		bundle:  filepath.Join(root, "outer", "bundle", "vault.age"),
		key:     filepath.Join(root, "identity", "key.txt"),
		custody: WindowsCustody{ProvisionerSID: owner, CustodianSID: owner, DaemonSID: fixtureDaemon},
		pins:    NewWindowsVaultPins(sha256.Sum256(ciphertext), sha256.Sum256(key)),
	}
	for _, leaf := range []struct {
		path, stage string
		data        []byte
	}{{fixture.bundle, "cipher-leaf", ciphertext}, {fixture.key, "identity-leaf", key}} {
		if err := os.WriteFile(leaf.path, leaf.data, 0600); err != nil {
			return winVaultFixture{}, leaf.stage + "-write", err
		}
		if err := protect(leaf.path); err != nil {
			return winVaultFixture{}, leaf.stage + "-acl", err
		}
	}
	return fixture, "", nil
}

func winWitnessSetupOutcome(err error) string {
	switch {
	case errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD):
		return "privilege-not-held"
	case errors.Is(err, os.ErrPermission):
		return "access-denied"
	case errors.Is(err, os.ErrNotExist):
		return "not-found"
	case errors.Is(err, windows.ERROR_INVALID_NAME):
		return "invalid-name"
	case errors.Is(err, windows.ERROR_INVALID_OWNER):
		return "invalid-owner"
	default:
		return "os-error"
	}
}

func logWinFixtureLeaf(t *testing.T, base, kind, path string, owner, daemon *windows.SID, pin [sha256.Size]byte, limit int) (string, bool) {
	t.Helper()
	file, dir, reason := inspectWinFixtureLeaf(path, owner, daemon)
	if file == nil {
		t.Logf("AB_CUSTODY_WITNESS base=%s leaf=%s phase=%s detail=%s depth=%d ace=%s mask=%08x", base, kind, reason.phase, reason.detail, reason.depth, reason.ace, reason.mask)
		return "", false
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(&boundedReader{src: file, remaining: limit})
	defer clear(data)
	t.Logf("AB_CUSTODY_WITNESS base=%s leaf=%s phase=qualified read_ok=%t pin_match=%t", base, kind, err == nil, err == nil && sha256.Sum256(data) == pin)
	return dir, true
}

func inspectWinFixtureLeaf(path string, owner, daemon *windows.SID) (*os.File, string, winCustodyWitness) {
	parts, ok := winCustodyPath(path)
	trace := winCustodyWitness{phase: "selector", detail: "invalid", ace: "none"}
	if !ok {
		return nil, "", trace
	}
	// Call the real mount selection. The callbacks only report how far it got.
	root, volume, err := openWinVolumeRoot(path[:3], func(drive string) string {
		device := queryWinDOSDevice(drive)
		trace.phase, trace.detail = "drive-map", "not-single-harddisk"
		suffix, ok := strings.CutPrefix(device, `\Device\HarddiskVolume`)
		if ok && suffix != "" && strings.IndexFunc(suffix, func(r rune) bool { return r < '0' || r > '9' }) == -1 {
			trace.phase, trace.detail = "mount-manager", "not-matched"
		}
		return device
	}, func(parent windows.Handle, name string, directory bool) (windows.Handle, error) {
		trace.phase, trace.detail = "volume-open", "native-refusal"
		handle, err := openWinRelative(parent, name, directory)
		trace.detail = nativeWinWitnessOpenResult(err)
		return handle, err
	})
	if err != nil {
		return nil, "", trace
	}
	var nameBuffer [maxWinCustodyPath + 64]uint16
	actual := winCanonicalName(root, nameBuffer[:])
	if !strings.EqualFold(actual, volume) {
		_ = windows.CloseHandle(root)
		trace.phase, trace.detail = "volume-identity", "not-matched"
		return nil, "", trace
	}
	if !isWinFixedNTFSRoot(root) {
		_ = windows.CloseHandle(root)
		trace.phase, trace.detail = "volume-profile", "not-fixed-ntfs"
		return nil, "", trace
	}
	if !isWinVaultObject(root, true, true, owner, daemon) {
		trace = describeWinRejectedObject(root, true, true, owner, daemon)
		_ = windows.CloseHandle(root)
		return nil, "", trace
	}
	canonical := strings.TrimSuffix(actual, `\`)
	depth := 0
	file, parent, err := walkWinVaultInput(root, volume, parts, owner, daemon, func(at windows.Handle, part string, directory bool) (windows.Handle, error) {
		depth++
		trace = winCustodyWitness{phase: "relative-open", detail: "native-refusal", depth: depth, ace: "none"}
		child, err := openWinRelative(at, part, directory)
		if err != nil {
			trace.detail = nativeWinWitnessOpenResult(err)
			return child, err
		}
		canonical += `\` + part
		got := winCanonicalName(child, nameBuffer[:])
		switch {
		case got == "":
			trace.phase, trace.detail = "relative-name", "unavailable"
		case got != canonical && strings.EqualFold(got, canonical):
			trace.phase, trace.detail = "relative-name", "case-only"
		case got != canonical:
			trace.phase, trace.detail = "relative-name", "not-matched"
		default:
			ancestor := depth < len(parts)-1
			if isWinVaultObject(child, directory, ancestor, owner, daemon) {
				trace.phase, trace.detail = "walk", "previously-qualified"
			} else {
				trace = describeWinRejectedObject(child, directory, ancestor, owner, daemon)
				trace.depth = depth
			}
		}
		return child, nil
	})
	if err != nil {
		return nil, "", trace
	}
	return file, parent, trace
}

func nativeWinWitnessOpenResult(err error) string {
	switch {
	case err == nil:
		return "opened"
	case errors.Is(err, windows.STATUS_ACCESS_DENIED):
		return "access-denied"
	case errors.Is(err, windows.STATUS_OBJECT_NAME_NOT_FOUND):
		return "name-not-found"
	case errors.Is(err, windows.STATUS_REPARSE_POINT_ENCOUNTERED):
		return "reparse-refusal"
	default:
		return "native-refusal"
	}
}

func describeWinRejectedObject(handle windows.Handle, directory, ancestor bool, owner, daemon *windows.SID) winCustodyWitness {
	result := winCustodyWitness{phase: "object", detail: "undetermined", ace: "none"}
	if kind, err := windows.GetFileType(handle); err != nil || kind != windows.FILE_TYPE_DISK {
		result.detail = "not-disk-file"
		return result
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		result.detail = "file-info-unavailable"
		return result
	}
	if info.FileAttributes&(windows.FILE_ATTRIBUTE_REPARSE_POINT|windows.FILE_ATTRIBUTE_DEVICE) != 0 {
		result.detail = "reparse-or-device"
		return result
	}
	if (info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0) != directory || !directory && info.NumberOfLinks != 1 {
		result.detail = "type-or-links"
		return result
	}
	sd, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		result.detail = "descriptor-unavailable"
		return result
	}
	actual, _, err := sd.Owner()
	if err != nil || actual == nil || !owner.Equals(actual) && (!ancestor || !IsWindowsSupervisorSID(actual)) {
		result.detail = "owner-policy"
		return result
	}
	acl, _, err := sd.DACL()
	if err != nil || acl == nil {
		result.detail = "dacl-unavailable"
		return result
	}
	for index := range uint32(acl.AceCount) {
		var ace *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(acl, index, &ace); err != nil {
			result.detail = "ace-unavailable"
			return result
		}
		switch ace.Header.AceType {
		case windows.ACCESS_DENIED_ACE_TYPE:
			continue
		case windows.ACCESS_ALLOWED_ACE_TYPE:
			if ace.Header.AceFlags&windows.INHERIT_ONLY_ACE != 0 {
				continue
			}
		default:
			result.detail = "ace-kind"
			return result
		}
		sid := (*windows.SID)(unsafe.Pointer(&ace.SidStart))
		if owner.Equals(sid) || IsWindowsSupervisorSID(sid) {
			continue
		}
		var allowed windows.ACCESS_MASK
		if daemon.Equals(sid) || ancestor {
			allowed = winReadOnly
		}
		if ancestor {
			allowed |= windows.FILE_WRITE_DATA | windows.FILE_APPEND_DATA
		}
		if extra := ace.Mask & ^allowed; extra != 0 {
			result.phase, result.detail, result.mask = "dacl", "extra-grant", extra
			switch {
			case sid.IsWellKnown(windows.WinCreatorOwnerSid):
				result.ace = "creator-owner"
			case sid.IsWellKnown(windows.WinWorldSid):
				result.ace = "world"
			case sid.IsWellKnown(windows.WinAuthenticatedUserSid):
				result.ace = "authenticated"
			case sid.IsWellKnown(windows.WinBuiltinUsersSid):
				result.ace = "users"
			case daemon.Equals(sid):
				result.ace = "daemon"
			default:
				result.ace = "other"
			}
			return result
		}
	}
	return result
}
