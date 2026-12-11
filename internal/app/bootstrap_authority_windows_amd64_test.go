package app

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"golang.org/x/sys/windows"
)

func TestBootstrapWindowsEnrollmentRequiresExactPrivatePins(t *testing.T) {
	const daemonSID = "S-1-5-21-1-2-3-1001"
	daemon, err := windows.StringToSid(daemonSID)
	mustWork(t, err)
	pin := sha256.Sum256([]byte("deployment fixture"))
	hexPin := hex.EncodeToString(pin[:])
	const manifest = `C:\deployment\revision-a\manifest.json`
	valid, err := json.Marshal(windowsEnrollmentRecord{
		Version: 1, EnrollmentID: "abcdefabcdefabcdefabcdefabcdefab", Revision: 1,
		Manifest: manifest, ManifestPin: hexPin,
		Provisioner: "S-1-5-21-1-2-3-1002", Custodian: "S-1-5-21-1-2-3-1003", Daemon: daemonSID,
		Ciphertext: hexPin, Identity: hexPin, Public: map[string]string{bootstrapPublicListener: hexPin},
	})
	mustWork(t, err)
	enrolled, err := decodeWindowsEnrollment(valid, daemon)
	mustWork(t, err)
	if enrolled.manifest != manifest || enrolled.pin != pin || enrolled.public[bootstrapPublicListener] != pin {
		t.Fatal("active record did not authenticate the selected manifest and certificate slot")
	}
	for _, tc := range []struct{ name, old, replacement string }{
		{"missing ciphertext pin", `"ciphertext_sha256":"` + hexPin + `",`, ""},
		{"missing identity pin", `"identity_sha256":"` + hexPin + `",`, ""},
		{"malformed identity pin", `"identity_sha256":"` + hexPin + `"`, `"identity_sha256":"enrollment-canary"`},
		{"duplicate identity pin", `"identity_sha256":`, `"identity_sha256":null,"identity_sha256":`},
		{"another daemon", daemonSID, "S-1-5-21-1-2-3-1004"},
		{"shared vault owners", "S-1-5-21-1-2-3-1003", "S-1-5-21-1-2-3-1002"},
		{"manifest alias", `revision-a\\manifest.json`, `revision-a\\.\\manifest.json`},
		{"unknown public slot", `"listener.cert"`, `"ignored.cert"`},
		{"empty revision", `"revision":1`, `"revision":0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := bytes.Replace(valid, []byte(tc.old), []byte(tc.replacement), 1)
			if bytes.Equal(input, valid) {
				t.Fatal("fixture did not apply the intended record change")
			}
			_, err := decodeWindowsEnrollment(input, daemon)
			if !errors.Is(err, errBootstrapCustody) || strings.Contains(err.Error(), "enrollment-canary") {
				t.Fatal("invalid active record did not fail with the fixed custody class")
			}
		})
	}
	t.Run("oversize otherwise valid document", func(t *testing.T) {
		input := append(bytes.Repeat([]byte{' '}, maxWindowsEnrollmentBytes), valid...)
		if _, err := decodeWindowsEnrollment(input, daemon); !errors.Is(err, errBootstrapCustody) {
			t.Fatal("oversize enrollment document was not refused")
		}
	})
}

func TestBootstrapWindowsNativeRegistryHandles(t *testing.T) {
	const rights = windows.READ_CONTROL | windows.KEY_ENUMERATE_SUB_KEYS
	root, err := openWindowsEnrollmentKey(0, nativeWindowsSoftware, rights)
	mustWork(t, err)
	defer func() { _ = windows.RegCloseKey(root) }()
	daemon, err := windows.StringToSid("S-1-5-21-1-2-3-1001")
	mustWork(t, err)
	if _, err := checkedWindowsEnrollmentKey(root, nativeWindowsSoftware, daemon, false); err != nil {
		t.Fatal("native machine SOFTWARE key did not satisfy the read-only ancestor profile")
	}
	if _, err := checkedWindowsEnrollmentKey(root, nativeWindowsSoftware+`\AgentBoard`, daemon, false); !errors.Is(err, errBootstrapCustody) {
		t.Fatal("real machine parent handle stood in for a different expected key")
	}
	microsoft, err := openWindowsEnrollmentKey(root, "Microsoft", rights)
	mustWork(t, err)
	defer func() { _ = windows.RegCloseKey(microsoft) }()
	nt, err := openWindowsEnrollmentKey(microsoft, "Windows NT", rights)
	mustWork(t, err)
	defer func() { _ = windows.RegCloseKey(nt) }()
	version, err := openWindowsEnrollmentKey(nt, "CurrentVersion", windows.KEY_QUERY_VALUE)
	mustWork(t, err)
	defer func() { _ = windows.RegCloseKey(version) }()
	name, err := windows.UTF16PtrFromString("CurrentMajorVersionNumber")
	mustWork(t, err)
	var data [4]byte
	size, kind := uint32(len(data)), uint32(0)
	mustWork(t, windows.RegQueryValueEx(version, name, nil, &kind, &data[0], &size))
	if kind != windows.REG_DWORD || size != uint32(len(data)) {
		t.Fatal("registry fixture was not the existing machine DWORD")
	}
	if _, err := readWindowsEnrollmentValue(version, "CurrentMajorVersionNumber"); !errors.Is(err, errBootstrapCustody) {
		t.Fatal("native registry reader accepted a non-binary active enrollment value")
	}
}

func TestBootstrapWindowsEnrollmentProtectsDaemonRecord(t *testing.T) {
	const daemonSID = "S-1-5-21-1-2-3-1001"
	daemon, err := windows.StringToSid(daemonSID)
	mustWork(t, err)
	const supervisor = "O:SYD:P(A;;KA;;;SY)"
	for _, tc := range []struct {
		name, sddl       string
		private, allowed bool
	}{
		{"supervisor and enrolled daemon", supervisor + "(A;;KR;;;" + daemonSID + ")", true, true},
		{"readable system ancestor", supervisor + "(A;;KR;;;BU)", false, true},
		{"another daemon can read the pin", supervisor + "(A;;KR;;;S-1-5-21-1-2-3-1004)", true, false},
		{"untrusted group can read pins", supervisor + "(A;;KR;;;AU)", true, false},
		{"enrolled daemon can write", supervisor + "(A;;KW;;;" + daemonSID + ")", true, false},
		{"untrusted writable ancestor", supervisor + "(A;;KW;;;BU)", false, false},
		{"untrusted owner", "O:BU D:(A;;KR;;;" + daemonSID + ")", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			security, err := windows.SecurityDescriptorFromString(strings.ReplaceAll(tc.sddl, " ", ""))
			mustWork(t, err)
			_, err = windowsEnrollmentKeyOwner(security, daemon, tc.private)
			if tc.allowed && err != nil || !tc.allowed && !errors.Is(err, errBootstrapCustody) {
				t.Fatal("unsafe registry security descriptor acceptance result")
			}
		})
	}
}
