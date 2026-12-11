package gateway

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type ManagedMcpUpstreamUse struct {
	CapabilityID  string
	Revision      string
	UpstreamTool  string
	PublicationID string
	Alias         string
}

type ManagedMcpUpstreamUsesPage struct {
	Uses          []ManagedMcpUpstreamUse
	NextPageToken string
	Unused        bool
}

func (s *Service) ListManagedMcpUpstreamUses(ctx context.Context, actor identity.Actor, upstreamID string, pageSize int, pageToken string) (ManagedMcpUpstreamUsesPage, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return ManagedMcpUpstreamUsesPage{}, err
	}
	if err := ValidateID(upstreamID); err != nil {
		return ManagedMcpUpstreamUsesPage{}, err
	}
	return s.store.ListManagedMcpUpstreamUses(ctx, actor.Namespace, upstreamID, pageSize, pageToken)
}

// Keep the exact upstream as the outer anchor so one statement distinguishes
// a missing upstream from an empty page, even when a binding changes between pages.
// Empty publication keys sort before real keys and identify the no-binding row.
const managedMcpUpstreamUsesSQL = `
WITH upstream AS (
    SELECT namespace, id, protocol FROM gateway_upstreams
    WHERE namespace=? AND id=? AND protocol='mcp'
), page AS (
    SELECT r.id, r.public_revision, r.upstream_tool,
           COALESCE(b.server_id, '') AS server_id, COALESCE(b.alias, '') AS alias
    FROM upstream u JOIN gateway_tool_revisions r
        ON r.namespace=u.namespace AND r.upstream_id=u.id AND r.protocol=u.protocol
    LEFT JOIN gateway_publications b
        ON b.namespace=r.namespace AND b.capability_id=r.id AND b.public_revision=r.public_revision
    WHERE (r.id, r.public_revision, r.upstream_tool, COALESCE(b.server_id, ''), COALESCE(b.alias, '')) > (?, ?, ?, ?, ?)
    ORDER BY r.id, r.public_revision, r.upstream_tool, server_id, alias
    LIMIT ?
)
SELECT COALESCE(p.id, ''), COALESCE(p.public_revision, ''), COALESCE(p.upstream_tool, ''),
       COALESCE(p.server_id, ''), COALESCE(p.alias, '')
FROM upstream u LEFT JOIN page p ON 1=1
ORDER BY p.id, p.public_revision, p.upstream_tool, p.server_id, p.alias`

func (s *registryReader) ListManagedMcpUpstreamUses(ctx context.Context, namespace, upstreamID string, pageSize int, pageToken string) (ManagedMcpUpstreamUsesPage, error) {
	if pageSize < 0 || pageSize > 100 {
		return ManagedMcpUpstreamUsesPage{}, fmt.Errorf("%w: invalid upstream uses page size", ErrInvalid)
	}
	if pageSize == 0 {
		pageSize = 50
	}
	var after ManagedMcpUpstreamUse
	if pageToken != "" {
		var ok bool
		after, ok = parseMcpUpstreamUsesToken(namespace, upstreamID, pageToken)
		if !ok {
			return ManagedMcpUpstreamUsesPage{}, fmt.Errorf("%w: invalid upstream uses page token", ErrInvalid)
		}
	}
	rows, err := s.query(ctx, managedMcpUpstreamUsesSQL, namespace, upstreamID,
		after.CapabilityID, after.Revision, after.UpstreamTool, after.PublicationID, after.Alias, pageSize+1)
	if err != nil {
		return ManagedMcpUpstreamUsesPage{}, err
	}
	defer func() { _ = rows.Close() }()
	var page ManagedMcpUpstreamUsesPage
	found := false
	for rows.Next() {
		found = true
		if len(page.Uses) == pageSize {
			page.NextPageToken = page.Uses[pageSize-1].pageToken(namespace, upstreamID)
			break
		}
		var use ManagedMcpUpstreamUse
		if err := rows.Scan(&use.CapabilityID, &use.Revision, &use.UpstreamTool, &use.PublicationID, &use.Alias); err != nil {
			return ManagedMcpUpstreamUsesPage{}, err
		}
		if use.CapabilityID != "" {
			page.Uses = append(page.Uses, use)
		}
	}
	if err := rows.Err(); err != nil {
		return ManagedMcpUpstreamUsesPage{}, err
	}
	if !found {
		return ManagedMcpUpstreamUsesPage{}, ErrNotFound
	}
	page.Unused = pageToken == "" && len(page.Uses) == 0
	return page, nil
}

func (use ManagedMcpUpstreamUse) pageToken(namespace, upstreamID string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strings.Join([]string{
		"1", namespace, upstreamID, use.CapabilityID, use.Revision, use.UpstreamTool, use.PublicationID, use.Alias,
	}, "\x00")))
}

func parseMcpUpstreamUsesToken(namespace, upstreamID, token string) (ManagedMcpUpstreamUse, bool) {
	const maxTokenLength = 1200 // Version, namespace, and six keys of at most 128 bytes each.
	if len(token) > maxTokenLength || strings.ContainsAny(token, "\r\n") {
		return ManagedMcpUpstreamUse{}, false
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil {
		return ManagedMcpUpstreamUse{}, false
	}
	parts := strings.SplitN(string(raw), "\x00", 8)
	if len(parts) != 8 || parts[0] != "1" || parts[1] != namespace || parts[2] != upstreamID ||
		!registryID.MatchString(parts[3]) || (parts[4] != "" && !registryID.MatchString(parts[4])) || !toolName.MatchString(parts[5]) {
		return ManagedMcpUpstreamUse{}, false
	}
	if (parts[6] != "" || parts[7] != "") && (!registryID.MatchString(parts[6]) || !toolName.MatchString(parts[7])) {
		return ManagedMcpUpstreamUse{}, false
	}
	return ManagedMcpUpstreamUse{
		CapabilityID:  parts[3],
		Revision:      parts[4],
		UpstreamTool:  parts[5],
		PublicationID: parts[6],
		Alias:         parts[7],
	}, true
}
