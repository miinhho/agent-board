package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"slices"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type Publication struct {
	Server     VirtualServer
	ContentTag string
}

type ManagedMcpTarget struct {
	CapabilityID string
	Revision     string
	UpstreamID   string
	UpstreamTool string
	Command      *CommandTarget
}

func (s *Service) ListGrants(ctx context.Context, actor identity.Actor) ([]Grant, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return nil, err
	}
	return s.store.ListGrants(ctx, actor.Namespace)
}

func (s *Service) ListManagedVirtualServers(ctx context.Context, actor identity.Actor) ([]string, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return nil, err
	}
	return s.store.ListManagedVirtualServers(ctx, actor.Namespace)
}

func (s *Service) GetManagedVirtualServer(ctx context.Context, actor identity.Actor, id string) (Publication, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return Publication{}, err
	}
	if err := ValidateID(id); err != nil {
		return Publication{}, err
	}
	return s.store.GetManagedVirtualServer(ctx, actor.Namespace, id)
}

func (s *Service) ListManagedMcpTargets(ctx context.Context, actor identity.Actor) ([]ManagedMcpTarget, error) {
	if err := s.authorizeOperator(ctx, actor); err != nil {
		return nil, err
	}
	return s.store.ListManagedMcpTargets(ctx, actor.Namespace)
}

// NewPublication sorts an owned binding slice and tags the complete publication.
func NewPublication(namespace string, server VirtualServer) Publication {
	slices.SortFunc(server.Tools, func(a, b ToolBinding) int { return strings.Compare(a.Alias, b.Alias) })
	return Publication{Server: server, ContentTag: publicationTag(namespace, server)}
}

func publicationTag(namespace string, server VirtualServer) string {
	h := sha256.New()
	var buf [binary.MaxVarintLen64]byte
	field := func(value string) {
		_, _ = h.Write(binary.AppendUvarint(buf[:0], uint64(len(value))))
		_, _ = io.WriteString(h, value)
	}
	field(namespace)
	field(server.ID)
	for _, binding := range server.Tools {
		field(binding.Alias)
		field(binding.CapabilityID)
		field(binding.Revision)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func validContentTag(tag string) bool {
	var digest [sha256.Size]byte
	if len(tag) != hex.EncodedLen(len(digest)) {
		return false
	}
	_, err := hex.Decode(digest[:], []byte(tag))
	return err == nil
}
