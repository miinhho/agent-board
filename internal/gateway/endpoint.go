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
func parseEndpoint(raw string) (*url.URL, error) {
	if len(raw) > 4096 || strings.ContainsAny(raw, "\\#") || strings.IndexFunc(raw, unicode.IsSpace) >= 0 {
		return nil, errInvalidEndpoint
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Opaque != "" || u.User != nil || u.RawQuery != "" || u.ForceQuery {
		return nil, errInvalidEndpoint
	}
	host := u.Hostname()
	if host == "" || strings.HasSuffix(u.Host, ":") {
		return nil, errInvalidEndpoint
	}
	if strings.HasPrefix(u.Host, "[") {
		if addr, err := netip.ParseAddr(host); err != nil || !addr.Is6() || addr.Zone() != "" {
			return nil, errInvalidEndpoint
		}
	} else {
		host = strings.TrimSuffix(host, ".")
		if len(host) > 253 {
			return nil, errInvalidEndpoint
		}
		for label := range strings.SplitSeq(host, ".") {
			if !dnsLabel.MatchString(label) {
				return nil, errInvalidEndpoint
			}
		}
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return nil, errInvalidEndpoint
		}
	}
	return u, nil
}

// ParseA2AEndpoint requires TLS except for literal loopback development addresses.
func ParseA2AEndpoint(raw string) (*url.URL, error) {
	u, err := parseEndpoint(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "https" {
		ip, err := netip.ParseAddr(u.Hostname())
		if err != nil || !ip.IsLoopback() {
			return nil, errInvalidEndpoint
		}
	}
	return u, nil
}

func ValidateA2AHTTPS(raw string) error {
	_, err := ParseA2AEndpoint(raw)
	return err
}
