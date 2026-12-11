package app

import (
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/bootstrapartifact"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"golang.org/x/sys/unix"
)

const linuxAccessEnrollmentPath = "/etc/agent-board/access-enrollment.json"

type linuxAccessEnrollmentRecord struct {
	Version       uint               `json:"version"`
	Purpose       string             `json:"purpose"`
	OperatorUID   uint32             `json:"operator_uid"`
	Database      linuxDirectoryPin  `json:"database"`
	Artifacts     *linuxDirectoryPin `json:"artifacts"`
	Identity      string             `json:"custodian_identity"`
	IdentityPin   string             `json:"identity_sha256"`
	AuthorityID   string             `json:"authority_id"`
	RequestID     string             `json:"request_id"`
	Administrator string             `json:"administrator"`
	CredentialID  string             `json:"credential_id"`
}

func prepareAccessEnrollment(phase string) (_ accessEnrollmentInputs, err error) {
	raw, err := readLinuxSupervisorInput(linuxAccessEnrollmentPath, 8<<10)
	if err != nil {
		return accessEnrollmentInputs{}, err
	}
	var record linuxAccessEnrollmentRecord
	uid, euid, suid := unix.Getresuid()
	if !decodeBootstrapJSON(raw, &record) || record.Version != 1 || record.Purpose != phase ||
		record.OperatorUID == 0 || int(record.OperatorUID) != uid || uid != euid || uid != suid {
		return accessEnrollmentInputs{}, errBootstrapCustody
	}
	namespace, err := openLinuxSQLiteNamespace(record.Database, record.OperatorUID)
	if err != nil {
		return accessEnrollmentInputs{}, err
	}
	inputs := accessEnrollmentInputs{database: filepath.Join(record.Database.Path, string(bootstrapAccessRole)+".sqlite")}
	var artifacts *os.File
	var key []byte
	inputs.close = func() {
		clear(key)
		if artifacts != nil {
			_ = artifacts.Close()
		}
		_ = namespace.Close()
	}
	defer func() {
		if err != nil {
			inputs.close()
		}
	}()
	if phase == "initialize-store" {
		inputs.syncDB = func() error {
			file, err := os.Open(inputs.database)
			if err != nil {
				return err
			}
			return errors.Join(file.Sync(), file.Close(), namespace.Sync())
		}
		return inputs, nil
	}
	if !validBootstrapHexID(record.AuthorityID) || !validBootstrapHexID(record.RequestID) ||
		!validBootstrapHexID(record.CredentialID) || record.Artifacts == nil ||
		(record.Database.Device == record.Artifacts.Device && record.Database.Inode == record.Artifacts.Inode) {
		return accessEnrollmentInputs{}, errBootstrapCustody
	}
	artifacts, err = openLinuxPrivateDirectory(*record.Artifacts, record.OperatorUID)
	if err != nil {
		return accessEnrollmentInputs{}, err
	}
	key, err = accessEnrollmentIdentity(record)
	if err != nil {
		return accessEnrollmentInputs{}, err
	}
	intent := access.BootstrapIntent{AuthorityID: record.AuthorityID, RequestID: record.RequestID,
		Principal: identity.Principal{Kind: identity.User, SubjectID: record.Administrator}, CredentialID: record.CredentialID}
	inputs.intent = intent
	if phase == "stage" {
		inputs.stage = func() error { return bootstrapartifact.Stage(artifacts, key, intent) }
	} else {
		inputs.load = func() (access.BootstrapStageReceipt, string, error) {
			return bootstrapartifact.Load(artifacts, key, intent)
		}
	}
	return inputs, nil
}

func accessEnrollmentIdentity(record linuxAccessEnrollmentRecord) ([]byte, error) {
	file, err := openLinuxSupervisorPath(record.Identity, false, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	fd := int(file.Fd())
	var st unix.Stat_t
	gid, egid, sgid := unix.Getresgid()
	if unix.Fstat(fd, &st) != nil || gid == 0 || gid != egid || gid != sgid || st.Gid != uint32(gid) ||
		st.Mode != unix.S_IFREG|0440 || !linuxPrivateACLAbsent(fd) {
		return nil, errBootstrapCustody
	}
	const maxNativeIdentity = 128
	key, err := io.ReadAll(io.LimitReader(file, maxNativeIdentity+1))
	if err != nil || len(key) == 0 || len(key) > maxNativeIdentity || !linuxInstalledDigest(key, record.IdentityPin) {
		clear(key)
		return nil, errBootstrapCustody
	}
	return key, nil
}
