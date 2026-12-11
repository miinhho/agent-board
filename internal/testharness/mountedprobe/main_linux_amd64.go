package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/mountedfile"
	"golang.org/x/sys/unix"
)

const parent = "/etc/agent-board/inputs"
const leaf = parent + "/vault.json"

var slot = mountedfile.Slot{Parent: parent, Name: "vault.json", UID: 27203, GID: 27209}

type mount struct {
	ID, Parent, Device, Path, Filesystem string
	RO, Private                          bool
}

type evidence struct {
	Case, Result, Digest, Self, Link string
	Groups                           []int
	Root, Directory, File            mount
	Device, Inode                    uint64
	UID, GID, Mode                   uint32
	Links                            uint64
	ACLAbsent                        bool
}

func main() {
	os.Exit(run())
}

func run() int {
	if len(os.Args) != 2 {
		return 1
	}
	e, err := observe(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "mounted probe precondition:", err)
		return 1
	}
	f, err := mountedfile.Open(slot, leaf)
	if e.Case == "docker_private_file" || e.Case == "k3s_secret_subpath" {
		if err != nil {
			fmt.Fprintln(os.Stderr, "mounted reader refused positive")
			return 1
		}
		readErr := readProof(f, &e)
		if errors.Join(readErr, f.Close()) != nil {
			fmt.Fprintln(os.Stderr, "mounted reader FD proof failed")
			return 1
		}
		e.Result = "opened"
	} else {
		if f != nil {
			_ = f.Close()
			return 1
		}
		if !errors.Is(err, mountedfile.ErrCustody) {
			return 1
		}
		e.Result = "custody"
	}
	if json.NewEncoder(os.Stdout).Encode(e) != nil {
		return 1
	}
	if e.Result == "custody" {
		return 2
	}
	return 0
}

func observe(name string) (e evidence, _ error) {
	e.Case = name
	switch name {
	case "docker_private_file", "docker_writable_file", "k3s_secret_subpath", "k3s_secret_directory":
	default:
		return e, errors.New("unknown case")
	}
	var proc unix.Statfs_t
	self, err := os.Readlink("/proc/self")
	if err != nil || self != "1" || os.Getpid() != 1 || unix.Statfs("/proc", &proc) != nil || proc.Type != unix.PROC_SUPER_MAGIC {
		return e, errors.New("not the genuine own PID-1 procfs")
	}
	e.Self = self
	groups, err := token()
	if err != nil {
		return e, err
	}
	e.Groups = groups
	info, err := os.ReadFile("/proc/1/mountinfo")
	if err != nil {
		return e, err
	}
	e.Root, _, err = pathMount("/", string(info))
	if err != nil {
		return e, err
	}
	e.Directory, _, err = pathMount(parent, string(info))
	if err != nil {
		return e, err
	}
	if name == "k3s_secret_directory" {
		e.Link, err = os.Readlink(leaf)
		if err != nil || e.Link != "..data/vault.json" || e.Directory.ID == e.Root.ID || e.Directory.Path != parent || e.Directory.Parent != e.Root.ID || e.Directory.Filesystem != "tmpfs" || !e.Directory.RO || !e.Directory.Private {
			return e, errors.New("did not observe the distinct projected Secret directory")
		}
		return e, nil
	}
	var st unix.Stat_t
	e.File, st, err = pathMount(leaf, string(info))
	if err != nil {
		return e, err
	}
	e.Device, e.Inode, e.UID, e.GID, e.Mode, e.Links = st.Dev, st.Ino, st.Uid, st.Gid, st.Mode, st.Nlink
	fs := "ext4"
	if name == "k3s_secret_subpath" {
		fs = "tmpfs"
	}
	if e.Directory.ID != e.Root.ID || e.File.ID == e.Root.ID || e.File.Parent != e.Directory.ID || e.File.Path != leaf || e.File.Filesystem != fs || !e.File.Private || e.File.RO != (name != "docker_writable_file") || st.Uid != 0 || st.Gid != slot.GID || st.Mode != unix.S_IFREG|0440 || st.Nlink != 1 {
		return e, errors.New("did not observe the intended actual file mount")
	}
	if name == "docker_writable_file" {
		// Rule out a different custody failure on the same staged file.
		fd, err := unix.Open(leaf, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return e, err
		}
		defer func() { _ = unix.Close(fd) }()
		if _, err := unix.Fgetxattr(fd, "system.posix_acl_access", nil); err != unix.ENODATA {
			return e, errors.New("writable bind does not present an ACL-free file")
		}
	}
	return e, nil
}

func token() ([]int, error) {
	status, err := os.ReadFile("/proc/1/status")
	if err != nil {
		return nil, err
	}
	uid, gid := strconv.Itoa(int(slot.UID)), strconv.Itoa(int(slot.GID))
	want := map[string]string{"Uid": strings.TrimSpace(strings.Repeat(uid+" ", 4)), "Gid": strings.TrimSpace(strings.Repeat(gid+" ", 4)), "Groups": gid, "NoNewPrivs": "1"}
	for _, key := range []string{"CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"} {
		want[key] = "0000000000000000"
	}
	forline := strings.SplitSeq(string(status), "\n")
	for row := range forline {
		key, val, _ := strings.Cut(row, ":")
		if target, found := want[key]; found {
			if strings.Join(strings.Fields(val), " ") != target {
				return nil, fmt.Errorf("unexpected %s", key)
			}
			delete(want, key)
		}
	}
	if len(want) != 0 {
		return nil, errors.New("incomplete token metadata")
	}
	return unix.Getgroups()
}

func pathMount(path, info string) (mount, unix.Stat_t, error) {
	var st unix.Stat_t
	fd, err := unix.Open(path, unix.O_PATH|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return mount{}, st, err
	}
	defer func() { _ = unix.Close(fd) }()
	if err := unix.Fstat(fd, &st); err != nil {
		return mount{}, st, err
	}
	id, err := fdMount(fd)
	if err != nil {
		return mount{}, st, err
	}
	var out mount
	dev := fmt.Sprintf("%d:%d", unix.Major(st.Dev), unix.Minor(st.Dev))
	for row := range strings.SplitSeq(info, "\n") {
		before, after, _ := strings.Cut(row, " - ")
		fields := strings.Split(before, " ")
		if fields[0] != id {
			continue
		}
		if out.ID != "" || len(fields) < 6 || fields[2] != dev || after == "" {
			return mount{}, st, errors.New("ambiguous mount record")
		}
		kind, _, _ := strings.Cut(after, " ")
		out = mount{ID: id, Parent: fields[1], Device: dev, Path: fields[4], Filesystem: kind, RO: strings.HasPrefix(fields[5]+",", "ro,"), Private: true}
		for _, opt := range fields[6:] {
			tag, _, _ := strings.Cut(opt, ":")
			switch tag {
			case "shared", "master", "propagate_from", "unbindable":
				out.Private = false
			}
		}
	}
	if out.ID == "" {
		return mount{}, st, errors.New("missing mount record")
	}
	return out, st, nil
}

func fdMount(fd int) (string, error) {
	b, err := os.ReadFile("/proc/1/fdinfo/" + strconv.Itoa(fd))
	if err != nil {
		return "", err
	}
	for row := range strings.SplitSeq(string(b), "\n") {
		if id, ok := strings.CutPrefix(row, "mnt_id:"); ok {
			return strings.TrimSpace(id), nil
		}
	}
	return "", errors.New("missing FD mount identity")
}

func readProof(f *os.File, e *evidence) error {
	fd := int(f.Fd())
	var st unix.Stat_t
	id, err := fdMount(fd)
	if err != nil || unix.Fstat(fd, &st) != nil || id != e.File.ID || st.Dev != e.Device || st.Ino != e.Inode {
		return errors.New("returned a different inode or mount")
	}
	if _, err := unix.Fgetxattr(fd, "system.posix_acl_access", nil); err != unix.ENODATA {
		return errors.New("access ACL absence not proven on returned FD")
	}
	e.ACLAbsent = true
	b, err := io.ReadAll(io.LimitReader(f, 33))
	if err != nil || len(b) != 32 {
		return errors.New("did not read the 32-byte challenge")
	}
	digest := sha256.Sum256(b)
	e.Digest = hex.EncodeToString(digest[:])
	return nil
}
