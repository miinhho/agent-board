package app

import (
	"encoding/json"
	"io"
	"os"
	"runtime"

	"github.com/miinhho/agent-board/internal/platform/mountedfile"
	"golang.org/x/sys/unix"
)

const (
	linuxMountedInputDir = "/etc/agent-board/input"
	linuxMountedManifest = "deployment.json"
)

type linuxMountedEnrollment struct {
	Version        uint               `json:"version"`
	AuthorityID    string             `json:"authority_id"`
	ManifestPin    string             `json:"manifest_sha256"`
	SecretPin      string             `json:"snapshot_sha256"`
	IdentityPin    json.RawMessage    `json:"identity_sha256"`
	Public         map[string]string  `json:"public_sha256"`
	AccessState    *linuxDirectoryPin `json:"access_state"`
	InboxState     *linuxDirectoryPin `json:"inbox_state"`
	WorkspaceState *linuxDirectoryPin `json:"workspace_state"`
	ExecutionState *linuxDirectoryPin `json:"execution_state"`
	GatewayState   *linuxDirectoryPin `json:"gateway_state"`
}

// CheckManifest returns a fixed refusal category or an empty string on success.
// Ordinary Linux processes are not enrolled mounted-secret service launches.
func CheckManifest(path string) string {
	_, err := prepareLinuxMountedManifest(path, nil)
	return bootstrapFailureCategory(err)
}

// The installed launcher owns these individual immutable mounts, the executable
// and its argv. The app validates the same acquired bytes it uses in preflight;
// neither CLI arguments nor the manifest supply the enrollment trust pins.
func prepareLinuxMountedManifest(path string, installed *linuxMountedEnrollment) (bootstrapReady, error) {
	if os.Getpid() != 1 {
		return bootstrapReady{}, errBootstrapSource
	}
	if path != linuxMountedInputDir+"/"+linuxMountedManifest {
		return bootstrapReady{}, errBootstrapCustody
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	uid, gid, ok := linuxMountedCredentials()
	if !ok {
		return bootstrapReady{}, errBootstrapCustody
	}
	openSlot := func(name string) (io.ReadCloser, error) {
		file, err := mountedfile.Open(mountedfile.Slot{Parent: linuxMountedInputDir, Name: name, UID: uid, GID: gid}, linuxMountedInputDir+"/"+name)
		if err != nil {
			return nil, errBootstrapCustody
		}
		return file, nil
	}
	readSlot := func(name string, limit int) ([]byte, error) {
		file, err := openSlot(name)
		if err != nil {
			return nil, err
		}
		defer func() { _ = file.Close() }()
		data, err := io.ReadAll(io.LimitReader(file, int64(limit)+1))
		if err != nil || len(data) == 0 || len(data) > limit {
			return nil, errBootstrapCustody
		}
		return data, nil
	}
	const maxEnrollmentBytes = 8 << 10
	raw, err := readSlot("enrollment.json", maxEnrollmentBytes)
	if err != nil {
		return bootstrapReady{}, err
	}
	var enrollment linuxMountedEnrollment
	if !decodeBootstrapJSON(raw, &enrollment) || enrollment.Version != 1 ||
		!validBootstrapHexID(enrollment.AuthorityID) || enrollment.Public == nil {
		return bootstrapReady{}, errBootstrapCustody
	}
	for slot := range enrollment.Public {
		if !validBootstrapPublicSlot(slot) {
			return bootstrapReady{}, errBootstrapCustody
		}
	}
	manifest, err := readSlot(linuxMountedManifest, maxManifestBytes)
	if err != nil || !linuxInstalledDigest(manifest, enrollment.ManifestPin) {
		return bootstrapReady{}, errBootstrapCustody
	}
	plan, err := parseBootstrapManifest(manifest, linuxMountedInputDir)
	if err != nil {
		return bootstrapReady{}, err
	}
	if plan.access.authorityID != enrollment.AuthorityID {
		return bootstrapReady{}, errBootstrapCustody
	}
	secrets, err := plan.secrets.selectMounted(linuxMountedInputDir, enrollment.SecretPin, enrollment.IdentityPin)
	if err != nil {
		return bootstrapReady{}, err
	}
	var workspaceDatabase string
	if plan.workspace != nil && plan.workspace.limits != nil {
		workspaceDatabase = plan.databases[Workspace].sqlite
	}
	selections := [...]struct {
		database string
		pin      *linuxDirectoryPin
	}{
		{plan.access.database, enrollment.AccessState},
		{plan.databases[Inbox].sqlite, enrollment.InboxState},
		{workspaceDatabase, enrollment.WorkspaceState},
		{plan.databases[Execution].sqlite, enrollment.ExecutionState},
		{plan.databases[Gateway].sqlite, enrollment.GatewayState},
	}
	for i, selection := range selections {
		if (selection.database == "") != (selection.pin == nil) ||
			selection.pin != nil && !selection.pin.matchesDatabase(selection.database) {
			return bootstrapReady{}, errBootstrapCustody
		}
		if selection.pin != nil {
			for _, other := range selections[:i] {
				if pin := other.pin; pin != nil && pin.Device == selection.pin.Device && pin.Inode == selection.pin.Inode {
					return bootstrapReady{}, errBootstrapCustody
				}
			}
		}
	}
	if err := plan.validateInstalledListeners(); err != nil {
		return bootstrapReady{}, err
	}
	var storage [maxBootstrapPublicFiles]bootstrapPublicFile
	selected := plan.publicFiles(storage[:0])
	if len(selected) != len(enrollment.Public) {
		return bootstrapReady{}, errBootstrapCustody
	}
	in, err := readBootstrapPublic(selected, func(file bootstrapPublicFile) ([]byte, error) {
		pin, installed := enrollment.Public[file.slot]
		if !installed || file.path != linuxMountedInputDir+"/"+file.slot {
			return nil, errBootstrapCustody
		}
		data, err := readSlot(file.slot, maxCertificateBytes)
		if err != nil || !linuxInstalledDigest(data, pin) {
			return nil, errBootstrapCustody
		}
		return data, nil
	})
	if err != nil {
		return bootstrapReady{}, err
	}
	ready, err := plan.preflightMounted(in, secrets, openSlot)
	if err == nil && installed != nil {
		*installed = enrollment
	}
	return ready, err
}

func linuxMountedCredentials() (uid, gid uint32, ok bool) {
	ruid, euid, suid := unix.Getresuid()
	rgid, egid, sgid := unix.Getresgid()
	fsuid, uidErr := unix.SetfsuidRetUid(-1)
	fsgid, gidErr := unix.SetfsgidRetGid(-1)
	nnp, err := unix.PrctlRetInt(unix.PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0)
	if err != nil || nnp != 1 || ruid == 0 || rgid == 0 || ruid != euid || ruid != suid || rgid != egid || rgid != sgid ||
		uidErr != nil || gidErr != nil || fsuid != ruid || fsgid != rgid {
		return 0, 0, false
	}
	var caps [2]unix.CapUserData
	if unix.Capget(&unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}, &caps[0]) != nil || caps != [2]unix.CapUserData{} {
		return 0, 0, false
	}
	for capability := range 64 {
		value, err := unix.PrctlRetInt(unix.PR_CAPBSET_READ, uintptr(capability), 0, 0, 0)
		if err == unix.EINVAL && capability > unix.CAP_SETFCAP {
			break
		}
		if err != nil || value != 0 {
			return 0, 0, false
		}
	}
	return uint32(ruid), uint32(rgid), true
}
