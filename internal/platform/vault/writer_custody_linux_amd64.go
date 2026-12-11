package vault

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"sync"

	"filippo.io/age"
	"golang.org/x/sys/unix"
)

// LinuxVaultCustodyRequest describes the exact authorized maintenance operation.
// The proposed identity remains private to the custodian until approval.
type LinuxVaultCustodyRequest struct {
	Scope     string      `json:"scope"`
	Intent    VaultIntent `json:"intent"`
	Challenge EntryID     `json:"challenge"`
	Purpose   string      `json:"purpose"`
}

// A stage approval is deliberately not permission to activate it.
const (
	VaultCustodyRead     = "read"
	VaultCustodyStage    = "stage"
	VaultCustodyActivate = "activate"
)

// LinuxVaultCustodyChannel is a connected, supervisor-selected AF_UNIX
// SOCK_SEQPACKET endpoint. Socket paths and user-supplied peer assertions are
// never interpreted here. A pre-fork socketpair cannot attest an exec'd actor.
type LinuxVaultCustodyChannel struct {
	conn    *net.UnixConn
	peer    uint32
	mu      sync.Mutex
	profile *vaultWriterFS
	gid     uint32
}

// OpenLinuxVaultCustodyChannel checks the custodian UID using SO_PEERCRED.
// The supervisor selects a private endpoint connected under the actual peer
// credentials, with an operation-appropriate deadline on the socket.
func OpenLinuxVaultCustodyChannel(profile LinuxVaultWriteProfile, conn *net.UnixConn) (*LinuxVaultCustodyChannel, error) {
	fs, err := verifyWriterProfile(profile, profile.ProvisionerUID)
	if err != nil || !writerPeer(conn, profile.CustodianUID) {
		return nil, ErrWriterCustody
	}
	return &LinuxVaultCustodyChannel{conn: conn, peer: profile.CustodianUID, profile: fs, gid: profile.DaemonGID}, nil
}

// ServeLinuxVaultCustody authenticates the provisioner and returns only a
// post-sync descriptor for each request approved by the custodian. The passed
// directory is the supervisor-pinned custody root, not a request path.
func ServeLinuxVaultCustody(profile LinuxVaultWriteProfile, directory *os.File, conn *net.UnixConn, authorize func(LinuxVaultCustodyRequest) bool) error {
	fs, err := verifyWriterProfile(profile, profile.CustodianUID)
	if err != nil || authorize == nil || !writerPeer(conn, profile.ProvisionerUID) {
		return ErrWriterCustody
	}
	dir, err := fs.primaryDirectory(directory, profile.CustodianUID, profile.DaemonGID)
	if err != nil {
		return err
	}
	return serveLinuxVaultCustody(dir, conn, authorize)
}

// CreateLinuxVaultIdentity generates a fresh immutable native age identity in
// the separately supervised custody root. Only its locator and public recipient
// are returned. It is not selected or approved for any operation yet.
func CreateLinuxVaultIdentity(profile LinuxVaultWriteProfile, directory *os.File) (EntryID, *age.X25519Recipient, error) {
	fs, err := verifyWriterProfile(profile, profile.CustodianUID)
	if err != nil {
		return "", nil, err
	}
	dir, err := fs.primaryDirectory(directory, profile.CustodianUID, profile.DaemonGID)
	if err != nil {
		return "", nil, err
	}
	return makeLinuxVaultIdentity(dir)
}

func makeLinuxVaultIdentity(dir vaultDir) (EntryID, *age.X25519Recipient, error) {
	id, err := newVaultID()
	if err != nil {
		return "", nil, err
	}
	//nolint:staticcheck // This approved custody mode interoperates with the native X25519 reader.
	identity, err := age.GenerateX25519Identity()
	if err != nil {
		return "", nil, ErrCredential
	}
	err = dir.publish(identityName(id), false, func(file *os.File) error {
		if _, err := io.WriteString(file, identity.String()+"\n"); err != nil {
			return ErrWriterStorage
		}
		return nil
	}, nil)
	if err != nil {
		return "", nil, err
	}
	return id, identity.Recipient(), nil
}

func currentIdentityRequest(scope string, location VaultEnrollment, revision VaultRevision) LinuxVaultCustodyRequest {
	return LinuxVaultCustodyRequest{Scope: scope, Intent: VaultIntent{Enrollment: location, Proposed: revision}, Purpose: VaultCustodyRead}
}

func intentIdentityRequest(scope string, intent VaultIntent, purpose string) LinuxVaultCustodyRequest {
	return LinuxVaultCustodyRequest{Scope: scope, Intent: intent, Purpose: purpose}
}

func identityName(id EntryID) string { return "identity-" + string(id) + ".key" }

func writerPeer(conn *net.UnixConn, expected uint32) bool {
	if conn == nil {
		return false
	}
	raw, err := conn.SyscallConn()
	if err != nil {
		return false
	}
	var accepted bool
	err = raw.Control(func(fd uintptr) {
		kind, kindErr := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_TYPE)
		peer, peerErr := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		accepted = kindErr == nil && kind == unix.SOCK_SEQPACKET && peerErr == nil && peer.Pid > 0 && peer.Uid == expected
	})
	return err == nil && accepted
}

func serveLinuxVaultCustody(dir vaultDir, conn *net.UnixConn, authorize func(LinuxVaultCustodyRequest) bool) error {
	for {
		data, received, err := receiveCustody(conn)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if received >= 0 {
			_ = unix.Close(received)
			return ErrWriterCustody
		}
		var req LinuxVaultCustodyRequest
		if err != nil || parseVaultRecord(data, &req) != nil || !validName(req.Scope, 128) || !validIntent(req.Intent) || !validID(req.Challenge) ||
			req.Intent.Proposed.Mode != identityMode || !validVaultCustodyPurpose(req.Purpose) || !authorize(req) {
			return ErrWriterCustody
		}
		if err := approveCustody(dir, conn, data, req.Intent.Proposed.Identity); err != nil {
			return err
		}
	}
}

func validVaultCustodyPurpose(purpose string) bool {
	return purpose == VaultCustodyRead || purpose == VaultCustodyStage || purpose == VaultCustodyActivate
}

func approveCustody(dir vaultDir, conn *net.UnixConn, request []byte, id EntryID) error {
	key, err := dir.open(identityName(id))
	if err != nil {
		return ErrWriterCustody
	}
	defer closeWriterHandle(key)
	if key.Sync() != nil || dir.sync() != nil {
		return ErrWriterCustody
	}
	control := unix.UnixRights(int(key.Fd()))
	written, rights, err := conn.WriteMsgUnix(request, control, nil)
	if err != nil || written != len(request) || rights != len(control) {
		return ErrWriterCustody
	}
	return nil
}

func (c *LinuxVaultCustodyChannel) authorize(request LinuxVaultCustodyRequest) (*os.File, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	nonce, err := newVaultID()
	if err != nil {
		return nil, ErrWriterCustody
	}
	request.Challenge = nonce
	data, err := json.Marshal(request)
	if err != nil || len(data) > maxVaultRecord {
		return nil, ErrWriterCustody
	}
	n, _, err := c.conn.WriteMsgUnix(data, nil, nil)
	if err != nil || n != len(data) {
		return nil, ErrWriterCustody
	}
	response, fd, err := receiveCustody(c.conn)
	if fd < 0 {
		return nil, ErrWriterCustody
	}
	file := os.NewFile(uintptr(fd), "authorized vault identity")
	dir := vaultDir{profile: c.profile, owner: c.peer, gid: c.gid}
	if err != nil || string(response) != string(data) || !dir.validFile(file, true) {
		_ = file.Close()
		return nil, ErrWriterCustody
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, ErrWriterCustody
	}
	return file, nil
}

func receiveCustody(conn *net.UnixConn) ([]byte, int, error) {
	data := make([]byte, maxVaultRecord)
	control := make([]byte, unix.CmsgSpace(4))
	n, rights, flags, _, err := conn.ReadMsgUnix(data, control)
	if rights == 0 && flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 {
		return nil, -1, ErrWriterCustody
	}
	if rights == 0 {
		return data[:n], -1, err
	}
	messages, parseErr := unix.ParseSocketControlMessage(control[:rights])
	var fd = -1
	for _, message := range messages {
		fds, parseErr := unix.ParseUnixRights(&message)
		if parseErr != nil || len(fds) != 1 || fd >= 0 {
			for _, received := range fds {
				_ = unix.Close(received)
			}
			if fd >= 0 {
				_ = unix.Close(fd)
			}
			return nil, -1, ErrWriterCustody
		}
		fd = fds[0]
	}
	if err != nil || parseErr != nil || flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
		return nil, -1, ErrWriterCustody
	}
	return data[:n], fd, nil
}
