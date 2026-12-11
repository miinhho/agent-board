package storage

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/sqlitegen"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func upsertSQLiteUpstream(ctx context.Context, q *sqlitegen.Queries, namespace string, u gateway.Upstream) error {
	result, err := q.UpsertUpstream(ctx, sqlitegen.UpsertUpstreamParams{Namespace: namespace, ID: u.ID, Protocol: string(u.Protocol), Endpoint: u.Endpoint})
	return requireChange(result, err, gateway.ErrConflict)
}

func (s *SQLiteStore) PutUpstream(ctx context.Context, namespace string, u gateway.Upstream) error {
	return upsertSQLiteUpstream(ctx, sqlitegen.New(s.db), namespace, u)
}

func (s *SQLiteStore) RegisterA2AInterface(ctx context.Context, namespace, id, endpoint string, streaming, push bool) error {
	return inTransaction(ctx, s.db, nil, func(tx *sql.Tx) error {
		q := sqlitegen.New(tx)
		if err := upsertSQLiteUpstream(ctx, q, namespace, gateway.Upstream{ID: id, Protocol: gateway.A2A, Endpoint: endpoint}); err != nil {
			return err
		}
		return q.InsertCard(ctx, sqlitegen.InsertCardParams{Namespace: namespace, UpstreamID: id, Streaming: int64(flag(streaming)), Push: int64(flag(push))})
	})
}

func (s *SQLiteStore) PutCapability(ctx context.Context, namespace string, c gateway.Capability) error {
	q := sqlitegen.New(s.db)
	if c.Command != nil || c.Protocol == gateway.MCP {
		var target gateway.CommandTarget
		if c.Command != nil {
			target = *c.Command
		}
		result, err := q.UpsertTool(ctx, sqlitegen.UpsertToolParams{Namespace: namespace, ID: c.ID, PublicRevision: c.Revision, UpstreamID: c.UpstreamID, Protocol: string(c.Protocol), UpstreamTool: c.UpstreamTool, CommandID: target.ID, CommandRevision: target.Revision, Permission: c.Permission, Description: c.Description, InputSchema: c.InputSchema, OutputSchema: c.OutputSchema})
		return requireChange(result, foreignKeyError(err), gateway.ErrConflict)
	}
	result, err := q.UpsertAgent(ctx, sqlitegen.UpsertAgentParams{Namespace: namespace, ID: c.ID, UpstreamID: c.UpstreamID, Protocol: string(c.Protocol), UpstreamTool: c.UpstreamTool, Permission: c.Permission, Description: c.Description})
	if errors.Is(foreignKeyError(err), gateway.ErrNotFound) {
		return fmt.Errorf("%w: upstream with matching protocol is not configured", gateway.ErrNotFound)
	}
	return requireChange(result, err, gateway.ErrConflict)
}

func (s *SQLiteStore) SetGrant(ctx context.Context, namespace string, g gateway.Grant, allowed bool) error {
	q := sqlitegen.New(s.db)
	args := sqlitegen.InsertGrantParams{Namespace: namespace, Kind: string(g.Kind), Subject: g.SubjectID, Permission: g.Permission}
	if allowed {
		return q.InsertGrant(ctx, args)
	}
	return q.DeleteGrant(ctx, sqlitegen.DeleteGrantParams(args))
}

func (s *SQLiteStore) PutVirtualServer(ctx context.Context, namespace string, server gateway.VirtualServer) error {
	return s.WriteVirtualServer(ctx, namespace, server, nil)
}

func (s *SQLiteStore) WriteVirtualServer(ctx context.Context, namespace string, server gateway.VirtualServer, tag *string) error {
	return s.writeVirtualServer(ctx, namespace, server, tag, true, nil)
}

func (s *SQLiteStore) WriteDirectPublication(ctx context.Context, namespace string, server gateway.VirtualServer, tag *string, approve gateway.CommandApproval) error {
	return s.writeVirtualServer(ctx, namespace, server, tag, false, approve)
}

func (s *SQLiteStore) writeVirtualServer(ctx context.Context, namespace string, server gateway.VirtualServer, tag *string, allowCommands bool, approve gateway.CommandApproval) error {
	return inTransaction(ctx, s.db, nil, func(tx *sql.Tx) error {
		q := sqlitegen.New(tx)
		if tag == nil || *tag == "" {
			result, err := q.EnsureVirtualServer(ctx, sqlitegen.EnsureVirtualServerParams{Namespace: namespace, ID: server.ID})
			if err != nil {
				return err
			}
			if tag != nil {
				if err := requireChange(result, nil, gateway.ErrConflict); err != nil {
					return err
				}
			}
		} else if err := matchPublication(ctx, tx, "sqlite", namespace, server.ID, *tag); err != nil {
			return err
		}
		if err := q.DeletePublication(ctx, sqlitegen.DeletePublicationParams{Namespace: namespace, ServerID: server.ID}); err != nil {
			return err
		}
		for _, b := range server.Tools {
			allowed, err := allowCommandPublication(ctx, tx, "sqlite", namespace, b, allowCommands, approve)
			if err != nil {
				return fmt.Errorf("bind virtual tool %q: %w", b.Alias, err)
			}
			result, err := q.BindVirtualTool(ctx, sqlitegen.BindVirtualToolParams{ServerID: server.ID, Alias: b.Alias, Namespace: namespace, CapabilityID: b.CapabilityID, PublicRevision: b.Revision, AllowCommands: allowed})
			if err := requireChange(result, err, gateway.ErrNotFound); err != nil {
				return fmt.Errorf("bind virtual tool %q: %w", b.Alias, err)
			}
		}
		return nil
	})
}

func (s *SQLiteStore) BindA2ATask(ctx context.Context, p identity.Actor, capabilityID, key string, route gateway.A2ATaskRoute) (string, error) {
	var id string
	// BEGIN IMMEDIATE keeps the denial classification in the write's authority snapshot.
	err := inTransaction(ctx, s.db, nil, func(tx *sql.Tx) error {
		q := sqlitegen.New(tx)
		var err error
		id, err = q.BindA2ATask(ctx, sqlitegen.BindA2ATaskParams{ID: rand.Text(), EndpointKey: key, UpstreamID: route.UpstreamID, ContextID: route.ContextID, Namespace: p.Namespace, CapabilityID: capabilityID, Kind: string(p.Kind), Subject: p.SubjectID, Endpoint: route.Endpoint})
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		target, err := q.ResolveA2A(ctx, sqlitegen.ResolveA2AParams{Namespace: p.Namespace, CapabilityID: capabilityID, Kind: string(p.Kind), Subject: p.SubjectID})
		if err != nil {
			return classifyLookup(err)
		}
		if target.Endpoint != route.Endpoint {
			return gateway.ErrUpstream
		}
		return fmt.Errorf("%w: conflicting A2A task binding", gateway.ErrUpstream)
	})
	if err != nil {
		return "", err
	}
	return id, nil
}
