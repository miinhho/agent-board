package gateway

import (
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

var (
	registryID         = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
	toolName           = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`)
	dnsLabel           = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$`)
	errInvalidEndpoint = fmt.Errorf("%w: invalid upstream HTTP(S) endpoint", ErrInvalid)
)

// Endpoint authority is configured separately, never embedded in the URL.
func validateEndpoint(raw string) error {
	if len(raw) > 4096 || strings.ContainsAny(raw, "\\#") || strings.IndexFunc(raw, unicode.IsSpace) >= 0 {
		return errInvalidEndpoint
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery {
		return errInvalidEndpoint
	}
	host := u.Hostname()
	if host == "" || strings.HasSuffix(u.Host, ":") {
		return errInvalidEndpoint
	}
	if strings.HasPrefix(u.Host, "[") {
		if addr, err := netip.ParseAddr(host); err != nil || !addr.Is6() || addr.Zone() != "" {
			return errInvalidEndpoint
		}
	} else {
		host = strings.TrimSuffix(host, ".")
		if len(host) > 253 {
			return errInvalidEndpoint
		}
		for label := range strings.SplitSeq(host, ".") {
			if !dnsLabel.MatchString(label) {
				return errInvalidEndpoint
			}
		}
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return errInvalidEndpoint
		}
	}
	return nil
}
