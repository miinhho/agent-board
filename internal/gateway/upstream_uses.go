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

// ReadMcpUpstreamUsesPage applies a cursor. The reader reports whether the
// upstream exists in the same snapshot as the returned bindings.
func ReadMcpUpstreamUsesPage(namespace, upstreamID string, pageSize int, pageToken string, read func(ManagedMcpUpstreamUse, int) (bool, []ManagedMcpUpstreamUse, error)) (ManagedMcpUpstreamUsesPage, error) {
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
	found, uses, err := read(after, pageSize+1)
	if err != nil {
		return ManagedMcpUpstreamUsesPage{}, err
	}
	if !found {
		return ManagedMcpUpstreamUsesPage{}, ErrNotFound
	}
	page := ManagedMcpUpstreamUsesPage{Uses: uses, Unused: pageToken == "" && len(uses) == 0}
	if len(uses) > pageSize {
		page.Uses = uses[:pageSize:pageSize]
		page.NextPageToken = uses[pageSize-1].pageToken(namespace, upstreamID)
	}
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
