package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/miinhho/agent-board/internal/platform/vault"
	"golang.org/x/sys/unix"
)

const linuxVaultCustodianRecord = "/etc/agent-board/vault-custodian.json"

type vaultCustodianRecord struct {
	Version            uint                              `json:"version"`
	Purpose            string                            `json:"purpose"`
	Kernel             string                            `json:"kernel_release"`
	Mount              string                            `json:"mount"`
	MountID            uint64                            `json:"mount_id"`
	Provisioner        uint32                            `json:"provisioner_uid"`
	Custodian          uint32                            `json:"custodian_uid"`
	DaemonGroup        uint32                            `json:"daemon_gid"`
	SocketGroup        uint32                            `json:"socket_gid"`
	Staging            string                            `json:"staging"`
	ProvisionerStaging string                            `json:"provisioner_staging"`
	Identities         string                            `json:"identities"`
	Socket             string                            `json:"custody_socket"`
	Scope              string                            `json:"scope"`
	Deployment         vault.EntryID                     `json:"deployment_id"`
	Roles              []string                          `json:"roles"`
	Locations          map[vault.EntryID]custodyLocation `json:"locations"`
}

func (r vaultCustodianPolicy) allowsRequest(req vault.LinuxVaultCustodyRequest) bool {
	var pinRoles *[]string
	if req.LaunchPin != nil {
		pinRoles = &req.LaunchPin.Roles
	}
	return r.allows(req.Scope, req.Purpose, req.Intent, pinRoles)
}

func runVaultCustodian(ctx context.Context, operation string, out io.Writer) error {
	content, err := readLinuxSupervisorInput(linuxVaultCustodianRecord, maxManifestBytes)
	if err != nil {
		return err
	}
	var r vaultCustodianRecord
	uid, euid, suid := unix.Getresuid()
	var uts unix.Utsname
	if !decodeBootstrapJSON(content, &r) || r.Version != 1 || r.Purpose != "agent-board-vault-custodian" ||
		r.Provisioner == 0 || r.Custodian == 0 || r.Provisioner == r.Custodian || r.DaemonGroup == 0 || r.SocketGroup == 0 || r.SocketGroup == r.DaemonGroup ||
		uint32(uid) != r.Custodian || uid != euid || uid != suid || r.MountID == 0 || r.Kernel == "" || unix.Uname(&uts) != nil || unix.ByteSliceToString(uts.Release[:]) != r.Kernel {
		return errBootstrapCustody
	}
	policy := vaultCustodianPolicy{Scope: r.Scope, Deployment: r.Deployment, Roles: r.Roles, Locations: r.Locations}
	if !policy.validPolicy() {
		return errBootstrapCustody
	}
	socketParent, socketName := filepath.Split(r.Socket)
	socketDir := filepath.Base(filepath.Dir(r.Socket))
	if !linuxCustodyBasename(socketName) || len(r.Socket) >= len(unix.RawSockaddrUnix{}.Path) ||
		filepath.Dir(r.Socket) != filepath.Join(r.Mount, socketDir) || r.Socket != filepath.Join(socketParent, socketName) {
		return errBootstrapCustody
	}
	dirs := [...]string{r.ProvisionerStaging, r.Staging, r.Identities, socketDir}
	for i, name := range dirs {
		if !linuxCustodyBasename(name) || slices.Contains(dirs[:i], name) {
			return errBootstrapCustody
		}
	}
	root, err := openLinuxSupervisorPath(r.Mount, true, true)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	var stat unix.Statx_t
	var fs unix.Statfs_t
	const mountMask = unix.STATX_MNT_ID | unix.STATX_INO
	if unix.Statx(int(root.Fd()), "", unix.AT_EMPTY_PATH, mountMask, &stat) != nil || stat.Mask&mountMask != mountMask || stat.Mnt_id != r.MountID || stat.Ino != 2 ||
		unix.Fstatfs(int(root.Fd()), &fs) != nil || fs.Type != unix.EXT4_SUPER_MAGIC || fs.Flags&unix.ST_RDONLY != 0 || !custodyDirectoryACLAbsent(int(root.Fd())) {
		return errBootstrapCustody
	}
	stage, err := openCustodyDirectory(root, r.Staging, r.Custodian, r.DaemonGroup, unix.S_ISGID|0700)
	if err != nil {
		return err
	}
	defer func() { _ = stage.Close() }()
	identities, err := openCustodyDirectory(root, r.Identities, r.Custodian, r.DaemonGroup, 0700)
	if err != nil {
		return err
	}
	defer func() { _ = identities.Close() }()
	profile := vault.LinuxVaultWriteProfile{Root: root, Staging: stage, KernelRelease: r.Kernel, ProvisionerUID: r.Provisioner, CustodianUID: r.Custodian, DaemonGID: r.DaemonGroup}
	if err := ctx.Err(); err != nil {
		return err
	}
	switch operation {
	case "custody-new-key":
		id, recipient, err := vault.CreateLinuxVaultIdentity(profile, identities)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(struct {
			ID        vault.EntryID `json:"id"`
			Recipient string        `json:"recipient"`
		}{id, recipient.String()})
	case "custody-listen":
		groups, err := unix.Getgroups()
		if err != nil || uint32(unix.Getgid()) == r.DaemonGroup || uint32(unix.Getegid()) == r.DaemonGroup || slices.Contains(groups, int(r.DaemonGroup)) {
			return errBootstrapCustody
		}
		parent, err := openCustodyDirectory(root, socketDir, r.Custodian, r.SocketGroup, unix.S_ISGID|0710)
		if err != nil {
			return err
		}
		defer func() { _ = parent.Close() }()
		return listenVaultCustody(ctx, parent, socketName, func(conn *net.UnixConn) {
			_ = vault.ServeLinuxVaultCustody(profile, identities, conn, policy.allowsRequest)
		})
	default:
		return errBootstrapCustody
	}
}

func linuxCustodyBasename(name string) bool {
	return validBootstrapName(name) && name != "." && name != ".."
}

func custodyDirectoryACLAbsent(fd int) bool {
	for _, name := range [...]string{"system.posix_acl_access", "system.posix_acl_default"} {
		if _, err := unix.Fgetxattr(fd, name, nil); err != unix.ENODATA {
			return false
		}
	}
	return true
}

func openCustodyDirectory(root *os.File, name string, uid, gid, mode uint32) (*os.File, error) {
	fd, err := unix.Openat2(int(root.Fd()), name, &unix.OpenHow{
		Flags: unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: linuxSupervisorResolve | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, errBootstrapCustody
	}
	var stat unix.Stat_t
	if unix.Fstat(fd, &stat) != nil || stat.Uid != uid || stat.Gid != gid || stat.Mode != unix.S_IFDIR|mode || !custodyDirectoryACLAbsent(fd) {
		_ = unix.Close(fd)
		return nil, errBootstrapCustody
	}
	return os.NewFile(uintptr(fd), "installed vault custodian directory"), nil
}

func listenVaultCustody(ctx context.Context, parent *os.File, name string, serve func(*net.UnixConn)) error {
	fd := int(parent.Fd())
	// The kernel resolves the held directory; do not unlink a pre-existing socket.
	addr := &net.UnixAddr{Name: fmt.Sprintf("/proc/self/fd/%d/%s", fd, name), Net: "unixpacket"}
	listener, err := net.ListenUnix(addr.Net, addr)
	if err != nil {
		return fmt.Errorf("%w: bind custody socket", errBootstrapCustody)
	}
	listener.SetUnlinkOnClose(false)
	defer func() { _ = unix.Unlinkat(fd, name, 0) }()
	defer func() { _ = listener.Close() }()
	if unix.Fchmodat(fd, name, 0660, 0) != nil {
		return fmt.Errorf("%w: set custody socket permissions", errBootstrapCustody)
	}

	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	var handlers sync.WaitGroup
	defer func() {
		cancel()
		stop()
		handlers.Wait()
	}()
	active := make(chan struct{}, 16)
	for {
		conn, err := listener.AcceptUnix()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("%w: accept custody connection", errBootstrapCustody)
		}
		select {
		case active <- struct{}{}:
		default:
			_ = conn.Close()
			continue
		}
		handlers.Add(1)
		go func() {
			defer handlers.Done()
			defer func() { <-active }()
			defer func() { _ = conn.Close() }()
			stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer stop()
			if conn.SetDeadline(time.Now().Add(10*time.Minute)) == nil && ctx.Err() == nil {
				serve(conn)
			}
		}()
	}
}
