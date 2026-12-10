package gateway

import (
	"context"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// A2ATaskRoute carries the upstream identifiers for a verified task owner.
type A2ATaskRoute struct {
	Endpoint           string
	RegistryUpstreamID string
	UpstreamID         string
	ContextID          string
}

// BindA2ATask stores an upstream Task only while its owner can use that route.
func (s *Service) BindA2ATask(ctx context.Context, p identity.Actor, capabilityID string, route A2ATaskRoute) (string, error) {
	if err := ValidatePrincipal(p); err != nil {
		return "", err
	}
	if err := ValidateID(capabilityID); err != nil {
		return "", err
	}
	key, err := a2aEndpointKey(route.Endpoint)
	if err != nil || route.UpstreamID == "" {
		if _, err := s.store.ResolveA2A(ctx, p, capabilityID); err != nil {
			return "", err
		}
		return "", ErrUpstream
	}
	return s.store.BindA2ATask(ctx, p, capabilityID, key, route)
}

// ResolveA2ATask checks owner, capability, current grant and original endpoint.
func (s *Service) ResolveA2ATask(ctx context.Context, p identity.Actor, capabilityID, id string) (A2ATaskRoute, error) {
	if err := ValidatePrincipal(p); err != nil {
		return A2ATaskRoute{}, err
	}
	return s.store.ResolveA2ATask(ctx, p, capabilityID, id)
}

// The key detects equivalent HTTP destinations, not distinct URL aliases of the
// same task namespace. Operators must register one URL for a shared namespace.
func a2aEndpointKey(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", err
	}
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if addr, err := netip.ParseAddr(host); err == nil {
		host = addr.String()
	}
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	} else {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			return "", err
		}
		port = strconv.FormatUint(n, 10)
	}
	return u.Scheme + "://" + net.JoinHostPort(host, port) + u.RequestURI(), nil
}
