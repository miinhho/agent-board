package app

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"filippo.io/age"
	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/unix"
)

const linuxVaultMaintenanceRecord = "/etc/agent-board/vault-maintenance.json"

type vaultMaintenanceRecord struct {
	Version       uint                     `json:"version"`
	Purpose       string                   `json:"purpose"`
	Kernel        string                   `json:"kernel_release"`
	Mount         string                   `json:"mount"`
	MountID       uint64                   `json:"mount_id"`
	Provisioner   uint32                   `json:"provisioner_uid"`
	Custodian     uint32                   `json:"custodian_uid"`
	DaemonGroup   uint32                   `json:"daemon_gid"`
	Deployment    vault.EntryID            `json:"deployment_id"`
	Staging       string                   `json:"staging"`
	Control       string                   `json:"control"`
	Locations     string                   `json:"locations"`
	Receipts      string                   `json:"receipts"`
	Backups       string                   `json:"backups"`
	Manifest      string                   `json:"manifest"`
	ManifestPin   string                   `json:"manifest_sha256"`
	Public        map[string]string        `json:"public_sha256"`
	CustodySocket string                   `json:"custody_socket"`
	Recipients    map[vault.EntryID]string `json:"recipients"`
}

type linuxVaultMaintenance struct {
	record      vaultMaintenanceRecord
	plan        bootstrapPlan
	profile     vault.LinuxVaultWriteProfile
	control     *os.File
	locations   *os.File
	receipts    *os.File
	backups     *os.File
	public      [maxBootstrapPublicFiles]bootstrapPublicFile
	publicCount int
	publicData  map[string][]byte
	writer      *vault.LinuxVaultWriter
	conn        net.Conn
}

func openVaultMaintenance(ctx context.Context, purpose string) (*vaultMaintenance, error) {
	m, err := openLinuxVaultMaintenance()
	if err != nil {
		return nil, err
	}
	if m.record.Purpose != purpose {
		m.close()
		return nil, errBootstrapCustody
	}
	if purpose == "install" {
		return &vaultMaintenance{close: m.close, install: func() error {
			return vault.InstallLinuxVaultAuthority(m.profile, m.control, m.plan.binding)
		}}, nil
	}
	if err := m.start(ctx); err != nil {
		m.close()
		return nil, err
	}
	return &vaultMaintenance{deployment: m.record.Deployment, plan: m.plan, readPublic: m.readPublic, writer: m.writer,
		receipts: m.receipts, backups: m.backups, recipient: m.recipient, close: m.close}, nil
}

func openLinuxVaultMaintenance() (_ *linuxVaultMaintenance, err error) {
	content, err := readLinuxSupervisorInput(linuxVaultMaintenanceRecord, maxManifestBytes)
	if err != nil {
		return nil, err
	}
	var r vaultMaintenanceRecord
	uid, euid, suid := unix.Getresuid()
	if !decodeBootstrapJSON(content, &r) || r.Version != 1 || r.Provisioner == 0 || r.Provisioner == r.Custodian ||
		r.Custodian == 0 || r.DaemonGroup == 0 || uid != int(r.Provisioner) || uid != euid || uid != suid ||
		!validBootstrapHexID(string(r.Deployment)) || r.MountID == 0 || !filepath.IsAbs(r.Manifest) || r.Public == nil {
		return nil, errBootstrapCustody
	}
	manifest, err := readLinuxSupervisorInput(r.Manifest, maxManifestBytes)
	if err != nil || !linuxInstalledDigest(manifest, r.ManifestPin) {
		return nil, errBootstrapCustody
	}
	plan, err := parseBootstrapManifest(manifest, filepath.Dir(r.Manifest))
	if err != nil {
		return nil, err
	}
	if plan.secrets.Source != "age" {
		return nil, errBootstrapSource
	}
	m := &linuxVaultMaintenance{record: r, plan: plan}
	defer func() {
		if err != nil {
			m.close()
		}
	}()
	selected := plan.publicFiles(m.public[:0])
	if len(selected) != len(r.Public) {
		return nil, errBootstrapCustody
	}
	m.publicCount = len(selected)
	m.publicData = make(map[string][]byte, len(selected))
	for _, file := range selected {
		data, err := readLinuxSupervisorInput(file.path, maxCertificateBytes)
		if err != nil || !linuxInstalledDigest(data, r.Public[file.slot]) {
			return nil, errBootstrapCustody
		}
		m.publicData[file.slot] = data
	}
	root, err := openLinuxSupervisorPath(r.Mount, true, true)
	if err != nil {
		return nil, err
	}
	m.profile = vault.LinuxVaultWriteProfile{Root: root, KernelRelease: r.Kernel,
		ProvisionerUID: r.Provisioner, CustodianUID: r.Custodian, DaemonGID: r.DaemonGroup}
	var stat unix.Statx_t
	const mountMask = unix.STATX_MNT_ID | unix.STATX_INO
	if unix.Statx(int(root.Fd()), "", unix.AT_EMPTY_PATH, mountMask, &stat) != nil ||
		stat.Mask&mountMask != mountMask || stat.Mnt_id != r.MountID || stat.Ino != 2 {
		return nil, errBootstrapCustody
	}
	var inodes [5]uint64
	for i, dir := range [...]struct {
		name string
		file **os.File
	}{
		{r.Staging, &m.profile.Staging}, {r.Control, &m.control}, {r.Locations, &m.locations},
		{r.Receipts, &m.receipts}, {r.Backups, &m.backups},
	} {
		if !validBootstrapName(dir.name) || dir.name == "." || dir.name == ".." || strings.ContainsRune(dir.name, '/') {
			return nil, errBootstrapCustody
		}
		fd, err := unix.Openat2(int(root.Fd()), dir.name, &unix.OpenHow{
			Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: linuxSupervisorResolve | unix.RESOLVE_NO_XDEV,
		})
		if err != nil {
			return nil, errBootstrapCustody
		}
		*dir.file = os.NewFile(uintptr(fd), "installed vault directory")
		if unix.Statx(fd, "", unix.AT_EMPTY_PATH, mountMask, &stat) != nil || stat.Mask&mountMask != mountMask ||
			stat.Mnt_id != r.MountID || slices.Contains(inodes[:i], stat.Ino) {
			return nil, errBootstrapCustody
		}
		inodes[i] = stat.Ino
	}
	return m, nil
}

func (m *linuxVaultMaintenance) start(ctx context.Context) error {
	var custody *vault.LinuxVaultCustodyChannel
	if m.record.CustodySocket != "" {
		if !filepath.IsAbs(m.record.CustodySocket) || !validBootstrapFilePath(m.record.CustodySocket) {
			return errBootstrapCustody
		}
		dialer := net.Dialer{Timeout: 5 * time.Second}
		conn, err := dialer.DialContext(ctx, "unixpacket", m.record.CustodySocket)
		if err != nil {
			return errBootstrapCustody
		}
		m.conn = conn
		if conn.SetDeadline(time.Now().Add(10*time.Minute)) != nil {
			return errBootstrapCustody
		}
		custody, err = vault.OpenLinuxVaultCustodyChannel(m.profile, conn.(*net.UnixConn))
		if err != nil {
			return err
		}
	}
	writer, err := vault.OpenLinuxVaultWriter(m.profile, m.control, m.locations, m.plan.binding, custody, m.validate)
	if err != nil {
		return err
	}
	m.writer = writer
	return nil
}

func (m *linuxVaultMaintenance) readPublic() (bootstrapInputs, error) {
	return readBootstrapPublic(m.public[:m.publicCount], func(f bootstrapPublicFile) ([]byte, error) {
		return m.publicData[f.slot], nil
	})
}

func (m *linuxVaultMaintenance) validate(snapshot *vault.Snapshot) error {
	in, err := m.readPublic()
	if err != nil {
		return err
	}
	_, err = m.plan.preflightSnapshot(in, snapshot)
	return err
}

func (m *linuxVaultMaintenance) recipient(id vault.EntryID) (vault.VaultUnlock, error) {
	if m.conn == nil || !validBootstrapHexID(string(id)) {
		return vault.VaultUnlock{}, errBootstrapCustody
	}
	//nolint:staticcheck // The native custody format uses a single X25519 recipient.
	r, err := age.ParseX25519Recipient(m.record.Recipients[id])
	if err != nil {
		return vault.VaultUnlock{}, fmt.Errorf("%w: missing installed recipient", errBootstrapCustody)
	}
	return vault.VaultUnlock{Identity: id, Recipient: r}, nil
}

func (m *linuxVaultMaintenance) close() {
	if m.writer != nil {
		_ = m.writer.Close()
	}
	if m.conn != nil {
		_ = m.conn.Close()
	}
	for _, file := range [...]*os.File{m.backups, m.receipts, m.locations, m.control, m.profile.Staging, m.profile.Root} {
		if file != nil {
			_ = file.Close()
		}
	}
}
