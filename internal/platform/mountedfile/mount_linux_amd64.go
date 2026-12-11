package mountedfile

import (
	"bufio"
	"io"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func mountID(fdinfo, fd int) string {
	f, err := openProcFile(fdinfo, strconv.Itoa(fd))
	if err != nil {
		return ""
	}
	defer func() { _ = f.Close() }()
	limit := &io.LimitedReader{R: f, N: 4097}
	scan := bufio.NewScanner(limit)
	var id string
	for scan.Scan() {
		value, ok := strings.CutPrefix(scan.Text(), "mnt_id:")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		n, err := strconv.ParseUint(value, 10, 32)
		if id != "" || err != nil || n == 0 {
			return ""
		}
		id = strconv.FormatUint(n, 10)
	}
	if scan.Err() != nil || limit.N == 0 {
		return ""
	}
	return id
}

type mount struct {
	id, point, device string
}

func newMount(id, point string, dev uint64) mount {
	major := strconv.FormatUint(uint64(unix.Major(dev)), 10)
	minor := strconv.FormatUint(uint64(unix.Minor(dev)), 10)
	return mount{id: id, point: point, device: major + ":" + minor}
}

func matchesMounts(info io.Reader, parent string, proc, leaf mount) bool {
	limit := &io.LimitedReader{R: info, N: 4<<20 + 1}
	scan := bufio.NewScanner(limit)
	var seenProc, seenLeaf bool
	for scan.Scan() {
		// The kernel uses ASCII spaces; Unicode whitespace in a backing
		// path is literal data, not a field separator.
		fields := strings.Split(scan.Text(), " ")
		if len(fields) < 10 {
			return false
		}
		// Literal slots use a restricted alphabet, so the kernel's octal
		// mount-point escapes cannot encode an alternative spelling of them.
		switch {
		case fields[0] == proc.id || fields[4] == proc.point:
			rest := fields[6:]
			for len(rest) > 0 && rest[0] != "-" {
				rest = rest[1:]
			}
			if seenProc || !proc.matches(fields, parent) || fields[3] != "/" || len(rest) != 4 || rest[1] != "proc" {
				return false
			}
			seenProc = true
		case fields[0] == leaf.id || fields[4] == leaf.point:
			if seenLeaf || !leaf.matches(fields, parent) || !readOnlyPrivate(fields) {
				return false
			}
			seenLeaf = true
		}
	}
	return seenProc && seenLeaf && scan.Err() == nil && limit.N != 0
}

func (m mount) matches(fields []string, parent string) bool {
	return fields[0] == m.id && fields[1] == parent && fields[2] == m.device && fields[4] == m.point
}

func readOnlyPrivate(fields []string) bool {
	var ro bool
	for option := range strings.SplitSeq(fields[5], ",") {
		switch option {
		case "rw":
			return false
		case "ro":
			if ro {
				return false
			}
			ro = true
		}
	}
	for i, field := range fields[6:] {
		if field == "-" {
			return ro && len(fields[6+i:]) == 4
		}
		tag, _, _ := strings.Cut(field, ":")
		switch tag {
		case "shared", "master", "propagate_from", "unbindable":
			return false
		}
	}
	return false
}
