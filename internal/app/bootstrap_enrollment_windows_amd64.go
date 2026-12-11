package app

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"

	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/windows"
)

const maxWindowsEnrollmentBytes = 8 << 10

const (
	bootstrapPublicListener = "listener.cert"
	bootstrapPublicAccessCA = "access.ca"
	bootstrapPublicInbox    = "access.client.inbox.cert"
	bootstrapPublicWork     = "access.client.workspace.cert"
	bootstrapPublicProvider = "workspace.ca"
	bootstrapPublicOTLPCA   = "telemetry.ca"
	bootstrapPublicOTLPCert = "telemetry.client.cert"
)

type windowsEnrollmentRecord struct {
	Version      uint              `json:"version"`
	EnrollmentID string            `json:"enrollment_id"`
	Revision     uint64            `json:"revision"`
	Manifest     string            `json:"manifest_path"`
	ManifestPin  string            `json:"manifest_sha256"`
	Provisioner  string            `json:"provisioner_sid"`
	Custodian    string            `json:"custodian_sid"`
	Daemon       string            `json:"daemon_sid"`
	Ciphertext   string            `json:"ciphertext_sha256"`
	Identity     string            `json:"identity_sha256"`
	Public       map[string]string `json:"public_sha256"`
}

type windowsEnrollment struct {
	manifest string
	pin      [sha256.Size]byte
	public   map[string][sha256.Size]byte
	custody  vault.WindowsCustody
	pair     vault.WindowsVaultPins
}

func decodeWindowsEnrollment(data []byte, daemon *windows.SID) (windowsEnrollment, error) {
	var record windowsEnrollmentRecord
	if len(data) > maxWindowsEnrollmentBytes || !decodeBootstrapJSON(data, &record) ||
		record.Version != 1 || record.Revision == 0 || !validBootstrapHexID(record.EnrollmentID) ||
		!filepath.IsAbs(record.Manifest) || filepath.Clean(record.Manifest) != record.Manifest ||
		!validBootstrapFilePath(record.Manifest) || record.Public == nil ||
		record.Daemon != daemon.String() || !vault.IsWindowsNamedSID(daemon) {
		return windowsEnrollment{}, errBootstrapCustody
	}
	provisioner, err := windows.StringToSid(record.Provisioner)
	if err != nil || !vault.IsWindowsNamedSID(provisioner) || record.Provisioner != provisioner.String() ||
		provisioner.Equals(daemon) || vault.IsWindowsSupervisorSID(provisioner) {
		return windowsEnrollment{}, errBootstrapCustody
	}
	custodian, err := windows.StringToSid(record.Custodian)
	if err != nil || !vault.IsWindowsNamedSID(custodian) || record.Custodian != custodian.String() ||
		custodian.Equals(daemon) || custodian.Equals(provisioner) || vault.IsWindowsSupervisorSID(custodian) {
		return windowsEnrollment{}, errBootstrapCustody
	}
	manifest, okManifest := windowsEnrollmentDigest(record.ManifestPin)
	cipher, okCipher := windowsEnrollmentDigest(record.Ciphertext)
	identity, okIdentity := windowsEnrollmentDigest(record.Identity)
	if !okManifest || !okCipher || !okIdentity {
		return windowsEnrollment{}, errBootstrapCustody
	}
	public := make(map[string][sha256.Size]byte, len(record.Public))
	for name, value := range record.Public {
		switch name {
		case bootstrapPublicListener, bootstrapPublicAccessCA, bootstrapPublicInbox, bootstrapPublicWork,
			bootstrapPublicProvider, bootstrapPublicOTLPCA, bootstrapPublicOTLPCert:
		default:
			return windowsEnrollment{}, errBootstrapCustody
		}
		digest, ok := windowsEnrollmentDigest(value)
		if !ok {
			return windowsEnrollment{}, errBootstrapCustody
		}
		public[name] = digest
	}
	return windowsEnrollment{
		manifest: record.Manifest, pin: manifest, public: public,
		custody: vault.WindowsCustody{ProvisionerSID: record.Provisioner, CustodianSID: record.Custodian, DaemonSID: record.Daemon},
		pair:    vault.NewWindowsVaultPins(cipher, identity),
	}, nil
}

func windowsEnrollmentDigest(src string) (digest [sha256.Size]byte, ok bool) {
	if len(src) == hex.EncodedLen(len(digest)) {
		_, err := hex.Decode(digest[:], []byte(src))
		ok = err == nil
	}
	return digest, ok
}
