package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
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

func (s *registryReader) ListGrants(ctx context.Context, namespace string) ([]Grant, error) {
	return queryMany(ctx, s.query, func(row *sql.Rows, out *Grant) error {
		return row.Scan(&out.Kind, &out.SubjectID, &out.Permission)
	}, `SELECT kind,subject,permission FROM gateway_grants WHERE namespace=? ORDER BY kind,subject,permission`, namespace)
}

func (s *registryReader) ListManagedVirtualServers(ctx context.Context, namespace string) ([]string, error) {
	return queryMany(ctx, s.query, func(row *sql.Rows, out *string) error { return row.Scan(out) },
		`SELECT id FROM gateway_virtual_servers WHERE namespace=? ORDER BY id`, namespace)
}

func (s *registryReader) GetManagedVirtualServer(ctx context.Context, namespace, id string) (Publication, error) {
	return readPublication(ctx, s.query, namespace, id)
}

func (s *registryReader) ListManagedMcpTargets(ctx context.Context, namespace string) ([]ManagedMcpTarget, error) {
	return queryMany(ctx, s.query, func(row *sql.Rows, out *ManagedMcpTarget) error {
		var upstreamID sql.NullString
		var command CommandTarget
		if err := row.Scan(&out.CapabilityID, &out.Revision, &upstreamID, &out.UpstreamTool, &command.ID, &command.Revision); err != nil {
			return err
		}
		out.UpstreamID = upstreamID.String
		if command.ID != "" {
			out.Command = &command
		}
		return nil
	}, `SELECT id,public_revision,upstream_id,upstream_tool,command_id,command_revision
		FROM gateway_tool_revisions WHERE namespace=? ORDER BY id,public_revision`, namespace)
}

func readPublication(ctx context.Context, query func(context.Context, string, ...any) (*sql.Rows, error), namespace, id string) (Publication, error) {
	rows, err := query(ctx, `SELECT b.alias,b.capability_id,b.public_revision
		FROM gateway_virtual_servers v LEFT JOIN gateway_publications b ON b.namespace=v.namespace AND b.server_id=v.id
		WHERE v.namespace=? AND v.id=?`, namespace, id)
	if err != nil {
		return Publication{}, err
	}
	defer func() { _ = rows.Close() }()
	server := VirtualServer{ID: id}
	found := false
	for rows.Next() {
		found = true
		var alias, capability, revision sql.NullString
		if err := rows.Scan(&alias, &capability, &revision); err != nil {
			return Publication{}, err
		}
		if alias.Valid {
			server.Tools = append(server.Tools, ToolBinding{Alias: alias.String, CapabilityID: capability.String, Revision: revision.String})
		}
	}
	if err := rows.Err(); err != nil {
		return Publication{}, err
	}
	if !found {
		return Publication{}, ErrNotFound
	}
	slices.SortFunc(server.Tools, func(a, b ToolBinding) int { return strings.Compare(a.Alias, b.Alias) })
	return Publication{Server: server, ContentTag: publicationTag(namespace, server)}, nil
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

func matchPublication(ctx context.Context, query func(context.Context, string, ...any) (*sql.Rows, error), namespace, id, tag string) error {
	current, err := readPublication(ctx, query, namespace, id)
	if errors.Is(err, ErrNotFound) || (err == nil && tag != current.ContentTag) {
		return ErrStalePublication
	}
	return err
}
