package gateway

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// A2ATaskRoute carries the upstream identifiers for a verified task owner.
type A2ATaskRoute struct {
	Endpoint   string
	UpstreamID string
	ContextID  string
}

// BindA2ATask stores an upstream Task only while its owner can use that route.
func (s *Service) BindA2ATask(ctx context.Context, p identity.Principal, capabilityID string, route A2ATaskRoute) (string, error) {
	if err := ValidatePrincipal(p); err != nil {
		return "", err
	}
	if err := ValidateID(capabilityID); err != nil {
		return "", err
	}
	key, err := a2aEndpointKey(route.Endpoint)
	if err != nil || route.UpstreamID == "" {
		if _, err := s.store.resolveA2A(ctx, p, capabilityID); err != nil {
			return "", err
		}
		return "", ErrUpstream
	}
	return s.store.bindA2ATask(ctx, p, capabilityID, key, route)
}

// ResolveA2ATask checks owner, capability, current grant and original endpoint.
func (s *Service) ResolveA2ATask(ctx context.Context, p identity.Principal, capabilityID, id string) (A2ATaskRoute, error) {
	if err := ValidatePrincipal(p); err != nil {
		return A2ATaskRoute{}, err
	}
	return s.store.resolveA2ATask(ctx, p, capabilityID, id)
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

func (s *SQLiteStore) bindA2ATask(ctx context.Context, p identity.Principal, capabilityID, key string, route A2ATaskRoute) (string, error) {
	// Keep the denial classification on the same authority snapshot as the
	// conditional write, even if another connection is updating the registry.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	var id string
	err = tx.QueryRowContext(ctx, `
INSERT INTO gateway_a2a_tasks(id, tenant, kind, subject, capability_id, endpoint, endpoint_key, upstream_id, context_id)
SELECT ?, c.tenant, g.kind, g.subject, c.id, u.endpoint, ?, ?, ? `+authorizedA2ARoute+` AND u.endpoint = ?
ON CONFLICT(endpoint_key, upstream_id) DO UPDATE SET id = gateway_a2a_tasks.id
WHERE tenant = excluded.tenant AND kind = excluded.kind AND subject = excluded.subject
  AND capability_id = excluded.capability_id AND endpoint = excluded.endpoint AND context_id = excluded.context_id
RETURNING id`, rand.Text(), key, route.UpstreamID, route.ContextID, p.TenantID, capabilityID, p.Kind, p.SubjectID, route.Endpoint).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		var endpoint string
		err := tx.QueryRowContext(ctx, `SELECT u.endpoint `+authorizedA2ARoute, p.TenantID, capabilityID, p.Kind, p.SubjectID).Scan(&endpoint)
		if err != nil {
			return "", classifyLookup(err)
		}
		if endpoint != route.Endpoint {
			return "", ErrUpstream
		}
		return "", fmt.Errorf("%w: conflicting A2A task binding", ErrUpstream)
	}
	if err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return id, nil
}

func (s *SQLiteStore) resolveA2ATask(ctx context.Context, p identity.Principal, capabilityID, id string) (A2ATaskRoute, error) {
	var route A2ATaskRoute
	err := s.db.QueryRowContext(ctx, `
SELECT t.endpoint, t.upstream_id, t.context_id
FROM gateway_a2a_tasks t
JOIN gateway_capabilities c ON c.tenant = t.tenant AND c.id = t.capability_id AND c.protocol = 'a2a'
JOIN gateway_upstreams u ON u.tenant = c.tenant AND u.id = c.upstream_id AND u.endpoint = t.endpoint
JOIN gateway_grants g ON g.tenant = t.tenant AND g.kind = t.kind AND g.subject = t.subject AND g.permission = c.permission
WHERE t.id = ? AND t.tenant = ? AND t.kind = ? AND t.subject = ? AND t.capability_id = ?`,
		id, p.TenantID, p.Kind, p.SubjectID, capabilityID).Scan(&route.Endpoint, &route.UpstreamID, &route.ContextID)
	return route, classifyLookup(err)
}
