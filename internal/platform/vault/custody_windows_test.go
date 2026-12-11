package vault

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf16"

	"filippo.io/age"
	"golang.org/x/sys/windows"
)

const fixtureDaemon = "S-1-5-80-1234-2345-3456-4567-5678"

func TestWindowsVolumeRejectsUnsupportedMappingsBeforeOpen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		mapping string // QueryDosDevice MULTI_SZ, not paths for the test to open.
	}{
		{"mapped SMB", "\\Device\\Mup\\server\\share\x00\x00"},
		{"mapped redirector", "\\Device\\LanmanRedirector\\;V:session\\server\\share\x00\x00"},
		{"subst", "\\??\\C:\\directory\x00\x00"},
		{"ambiguous", "\\Device\\HarddiskVolume3\x00\\Device\\HarddiskVolume2\x00\x00"},
		{"device component", "\\Device\\HarddiskVolume3\\directory\x00\x00"},
		{"missing", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := func(string) string { return singleWinDOSMapping(utf16.Encode([]rune(tc.mapping))) }
			requireNoWinRootOpen(t, `V:\`, query)
		})
	}
}

func TestWindowsVolumeUsesLocalMountIdentity(t *testing.T) {
	t.Parallel()
	fixture := newWinVaultFixture(t)
	drive := fixture.bundle[:3]
	device := queryWinDOSDevice(drive[:2])
	open := func(parent windows.Handle, path string, directory bool) (windows.Handle, error) {
		if parent != 0 || path != device+`\` || !directory {
			t.Fatalf("root open did not use the identified NT volume")
		}
		return openWinRelative(parent, path, directory)
	}
	root, _, err := openWinVolumeRoot(drive, queryWinDOSDevice, open)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = windows.CloseHandle(root) }()

	// Probe an actual unassigned DOS drive without modifying mappings or opening
	// anything. A direct device target alone cannot create a genuine mount point.
	mounted, err := windows.GetLogicalDrives()
	if err != nil {
		t.Fatal(err)
	}
	for letter := 'Z'; letter >= 'A'; letter-- {
		unassigned := string(letter) + `:\`
		if mounted&(1<<(letter-'A')) == 0 && queryWinDOSDevice(unassigned[:2]) == "" {
			requireNoWinRootOpen(t, unassigned, queryWinDOSDevice)
			requireNoWinRootOpen(t, unassigned, func(string) string { return device })
			t.Log("checked an unassigned DOS drive and an unmatched mount without opening either")
			return
		}
	}
	t.Log("no unused drive letter available for the read-only namespace probe")
}

func TestWindowsVaultTraversalClosesDirectoryHandles(t *testing.T) {
	// Deliberately not parallel: check the native handles before another test
	// can open a file and reuse a closed handle number.
	fixture := newWinVaultFixture(t)
	owner, daemon, _, err := fixture.custody.accounts()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		wrongVolume bool
		missingLeaf bool
	}{
		{name: "deep traversal"},
		{name: "wrong volume", wrongVolume: true},
		{name: "missing leaf", missingLeaf: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts, ok := winCustodyPath(fixture.bundle)
			if !ok {
				t.Fatal("invalid test fixture path")
			}
			if tc.missingLeaf {
				parts[len(parts)-1] = "missing.age"
			}
			root, volume, err := openWinVolumeRoot(fixture.bundle[:3], queryWinDOSDevice, openWinRelative)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wrongVolume {
				volume += "mismatch"
			}
			dirs := []windows.Handle{root}
			open := func(parent windows.Handle, name string, directory bool) (windows.Handle, error) {
				child, err := openWinRelative(parent, name, directory)
				if err == nil && directory {
					dirs = append(dirs, child)
				}
				return child, err
			}
			leaf, _, err := walkWinVaultInput(root, volume, parts, owner, daemon, open)
			for i, h := range dirs {
				if _, err := windows.GetFileType(h); err != windows.ERROR_INVALID_HANDLE {
					t.Errorf("directory handle %d was not closed", i)
				}
			}
			if tc.wrongVolume || tc.missingLeaf {
				if leaf != nil || err != ErrWindowsCustody {
					t.Error("invalid traversal did not fail closed")
				}
			} else if leaf == nil || err != nil {
				t.Error("valid traversal did not return an open leaf")
			}
			if leaf != nil {
				if kind, err := windows.GetFileType(windows.Handle(leaf.Fd())); kind != windows.FILE_TYPE_DISK || err != nil {
					t.Error("traversal cleanup closed the returned leaf")
				}
				if err := leaf.Close(); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

func requireNoWinRootOpen(t *testing.T, drive string, query func(string) string) {
	t.Helper()
	open := func(windows.Handle, string, bool) (windows.Handle, error) {
		t.Fatal("unsupported drive mapping reached the file-open boundary")
		return 0, nil
	}
	root, volume, err := openWinVolumeRoot(drive, query, open)
	if err != ErrWindowsCustody || root != 0 || volume != "" {
		t.Fatal("unsupported drive mapping did not fail closed")
	}
}

func TestWindowsLocalVaultCustody(t *testing.T) {
	t.Parallel()
	fixture := newWinVaultFixture(t)
	snapshot, err := ReadWindowsLocalX25519(fixture.bundle, fixture.key, fixture.custody, fixture.pins, binding())
	if err != nil {
		t.Fatal(err)
	}
	value, err := snapshot.Resolve(Ref{ID: entryID, Type: DatabasePassword})
	if err != nil || string(value) != "pass" || snapshot.Metadata().Generation != 17 {
		t.Fatal("protected opened pair did not resolve the expected generation and value")
	}

	t.Run("wrong explicit key", func(t *testing.T) {
		wrong := filepath.Join(filepath.Dir(fixture.key), "wrong.txt")
		key := []byte(newIdentity(t).String())
		fixture.write(t, wrong, key)
		pins := NewWindowsVaultPins(fixture.pins.ciphertext, sha256.Sum256(key))
		got, err := ReadWindowsLocalX25519(fixture.bundle, wrong, fixture.custody, pins, binding())
		requireRejected(t, got, err, ErrUnlock)
	})
	t.Run("same custody root", func(t *testing.T) {
		same := filepath.Join(filepath.Dir(fixture.bundle), "key.txt")
		fixture.write(t, same, []byte(fixture.keyText))
		got, err := ReadWindowsLocalX25519(fixture.bundle, same, fixture.custody, fixture.pins, binding())
		requireRejected(t, got, err, ErrWindowsCustody)
	})
	t.Run("hard-linked key", func(t *testing.T) {
		alias := filepath.Join(filepath.Dir(fixture.key), "alias.txt")
		if err := os.Link(fixture.key, alias); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(alias) })
		got, err := ReadWindowsLocalX25519(fixture.bundle, fixture.key, fixture.custody, fixture.pins, binding())
		requireRejected(t, got, err, ErrWindowsCustody)
	})
	t.Run("opened identity has unrelated reader", func(t *testing.T) {
		setWinTestDACL(t, fixture.key, fixture.custody.CustodianSID, "(A;;FR;;;WD)")
		t.Cleanup(func() { setWinTestDACL(t, fixture.key, fixture.custody.CustodianSID, "") })
		got, err := ReadWindowsLocalX25519(fixture.bundle, fixture.key, fixture.custody, fixture.pins, binding())
		requireRejected(t, got, err, ErrWindowsCustody)
	})
	t.Run("daemon can delete through vault parent", func(t *testing.T) {
		parent := filepath.Dir(fixture.bundle)
		setWinTestDACL(t, parent, fixture.custody.ProvisionerSID, "(A;;0x40;;;"+fixtureDaemon+")") // FILE_DELETE_CHILD
		t.Cleanup(func() { setWinTestDACL(t, parent, fixture.custody.ProvisionerSID, "") })
		got, err := ReadWindowsLocalX25519(fixture.bundle, fixture.key, fixture.custody, fixture.pins, binding())
		requireRejected(t, got, err, ErrWindowsCustody)
	})
	t.Run("inherited delete-child on earlier ancestor", func(t *testing.T) {
		// Propagate a delete-child grant only to directories below fixture.root.
		// The immediate vault root and both leaves keep protected DACLs.
		setWinTestDACL(t, fixture.root, fixture.custody.ProvisionerSID, "(A;CIIO;0x40;;;WD)") // FILE_DELETE_CHILD
		ancestor := filepath.Join(fixture.root, "inherited")
		vault := filepath.Join(ancestor, "bundle")
		if err := os.MkdirAll(vault, 0700); err != nil {
			t.Fatal(err)
		}
		setWinTestDACL(t, vault, fixture.custody.ProvisionerSID, "")
		data, err := os.ReadFile(fixture.bundle)
		if err != nil {
			t.Fatal(err)
		}
		bundle := filepath.Join(vault, "vault.age")
		fixture.write(t, bundle, data)
		got, err := ReadWindowsLocalX25519(bundle, fixture.key, fixture.custody, fixture.pins, binding())
		requireRejected(t, got, err, ErrWindowsCustody)
		setWinTestDACL(t, ancestor, fixture.custody.ProvisionerSID, "")
		if _, err := ReadWindowsLocalX25519(bundle, fixture.key, fixture.custody, fixture.pins, binding()); err != nil {
			t.Fatal("removing the inherited grant did not restore access to the protected pair")
		}
	})
}

func TestWindowsLocalVaultPinsExactContents(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"ciphertext", "identity"} {
		t.Run(name, func(t *testing.T) {
			f := newWinVaultFixture(t)
			ciphertext, err := os.ReadFile(f.bundle)
			if err != nil {
				t.Fatal(err)
			}
			path, key, want := f.key, []byte(f.keyText+"\r\n"), "pass"
			replacement := key
			if name == "ciphertext" {
				identity, err := age.ParseX25519Identity(f.keyText)
				if err != nil {
					t.Fatal("invalid fixture identity")
				}
				path, key, want = f.bundle, []byte(f.keyText), "different"
				document := strings.Replace(validJSON, "cGFzcw==", "ZGlmZmVyZW50", 1)
				ciphertext = encryptFixture(t, []byte(document), identity.Recipient())
				replacement = ciphertext
			}
			control, err := ReadX25519(bytes.NewReader(ciphertext), bytes.NewReader(key), binding())
			if err != nil {
				t.Fatal("replacement did not decrypt under the enrolled scope")
			}
			value, err := control.Resolve(Ref{ID: entryID, Type: DatabasePassword})
			if err != nil || string(value) != want {
				t.Fatal("replacement did not yield the expected value")
			}
			before, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, replacement, 0600); err != nil {
				t.Fatal(err)
			}
			after, err := os.Stat(path)
			if err != nil || !os.SameFile(before, after) {
				t.Fatal("fixture did not replace bytes on the same opened file ID")
			}
			got, err := ReadWindowsLocalX25519(f.bundle, f.key, f.custody, f.pins, binding())
			requireRejected(t, got, err, ErrWindowsCustody)
			reselected := NewWindowsVaultPins(sha256.Sum256(ciphertext), sha256.Sum256(key))
			if _, err := ReadWindowsLocalX25519(f.bundle, f.key, f.custody, reselected, binding()); err != nil {
				t.Fatal("fixture changed custody, not just the admitted bytes")
			}
		})
	}
}

func TestWindowsLocalVaultRefusesAlternateNames(t *testing.T) {
	t.Parallel()
	fixture := newWinVaultFixture(t)
	for _, path := range []string{
		`\\?\` + fixture.bundle,
		`\\.\` + fixture.bundle,
		`\\host\share\vault.age`,
		fixture.bundle + ":stream",
		fixture.bundle + ".",
		filepath.Dir(fixture.bundle) + `\..\bundle\vault.age`,
	} {
		got, err := ReadWindowsLocalX25519(path, fixture.key, fixture.custody, fixture.pins, binding())
		requireRejected(t, got, err, ErrWindowsCustody)
	}
	link := filepath.Join(fixture.root, "redirect")
	makeWinTestJunction(t, link, filepath.Dir(fixture.bundle))
	got, err := ReadWindowsLocalX25519(filepath.Join(link, "vault.age"), fixture.key, fixture.custody, fixture.pins, binding())
	requireRejected(t, got, err, ErrWindowsCustody)
}

type winVaultFixture struct {
	root    string
	bundle  string
	key     string
	keyText string
	custody WindowsCustody
	pins    WindowsVaultPins
}

func newWinVaultFixture(t *testing.T) winVaultFixture {
	t.Helper()
	// The hosted gate supplies its reviewed system-volume root. Local tests
	// default to the profile unless the caller supplies a trusted fixture base.
	base, supplied := os.LookupEnv("AGENT_BOARD_WINDOWS_TEST_ROOT")
	if !supplied {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		base = home
	} else if len(filepath.VolumeName(base)) != 2 || !filepath.IsAbs(base) || filepath.Clean(base) != base {
		t.Fatal("AGENT_BOARD_WINDOWS_TEST_ROOT must be a canonical absolute drive path")
	}
	root, err := os.MkdirTemp(base, "agent-board-vault-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove Windows vault fixture: %v", err)
		}
	})
	// Use the actual owner selected at creation and leave it unchanged.
	sd, err := windows.GetNamedSecurityInfo(root, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	if err != nil {
		t.Fatal(err)
	}
	sid, _, err := sd.Owner()
	if err != nil || sid == nil {
		t.Fatalf("cannot read fixture owner: %v", err)
	}
	owner := sid.String()
	setWinTestDACL(t, root, owner, "")
	for _, dir := range []string{"outer", `outer\bundle`, "identity"} {
		path := filepath.Join(root, dir)
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		setWinTestDACL(t, path, owner, "")
	}
	identity := newIdentity(t)
	fixture := winVaultFixture{
		root: root, bundle: filepath.Join(root, "outer", "bundle", "vault.age"), key: filepath.Join(root, "identity", "key.txt"), keyText: identity.String(),
		custody: WindowsCustody{ProvisionerSID: owner, CustodianSID: owner, DaemonSID: fixtureDaemon},
	}
	ciphertext := encryptFixture(t, []byte(validJSON), identity.Recipient())
	key := []byte(fixture.keyText)
	fixture.pins = NewWindowsVaultPins(sha256.Sum256(ciphertext), sha256.Sum256(key))
	fixture.write(t, fixture.bundle, ciphertext)
	fixture.write(t, fixture.key, key)
	return fixture
}

func (f winVaultFixture) write(t *testing.T, path string, payload []byte) {
	t.Helper()
	if err := os.WriteFile(path, payload, 0600); err != nil {
		t.Fatal(err)
	}
	setWinTestDACL(t, path, f.custody.CustodianSID, "")
}

func setWinTestDACL(t *testing.T, path, owner, extra string) {
	t.Helper()
	sddl := "D:P(A;OICI;FA;;;" + owner + ")(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FRFX;;;" + fixtureDaemon + ")" + extra
	sd, err := windows.SecurityDescriptorFromString(sddl)
	if err != nil {
		t.Fatal(err)
	}
	acl, _, err := sd.DACL()
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.SetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, acl, nil); err != nil {
		t.Fatal(err)
	}
}

func makeWinTestJunction(t *testing.T, path, target string) {
	t.Helper()
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(name, windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := windows.CloseHandle(h); err != nil {
			t.Error(err)
		}
	}()
	substitute, err := windows.UTF16FromString(`\??\` + target)
	if err != nil {
		t.Fatal(err)
	}
	display, err := windows.UTF16FromString(target)
	if err != nil {
		t.Fatal(err)
	}
	// Mount-point reparse buffer: fixed header, then UTF-16 target and display names.
	data := make([]byte, 16+2*(len(substitute)+len(display)))
	binary.LittleEndian.PutUint32(data[0:], windows.IO_REPARSE_TAG_MOUNT_POINT)
	binary.LittleEndian.PutUint16(data[4:], uint16(len(data)-8))
	binary.LittleEndian.PutUint16(data[10:], uint16(2*(len(substitute)-1)))
	binary.LittleEndian.PutUint16(data[12:], uint16(2*len(substitute)))
	binary.LittleEndian.PutUint16(data[14:], uint16(2*(len(display)-1)))
	for i, u := range append(substitute, display...) {
		binary.LittleEndian.PutUint16(data[16+2*i:], u)
	}
	var returned uint32
	if err := windows.DeviceIoControl(h, windows.FSCTL_SET_REPARSE_POINT, &data[0], uint32(len(data)), nil, 0, &returned, nil); err != nil {
		t.Fatal(err)
	}
}
