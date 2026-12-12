package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

func (s *ServerStore) transact(ctx context.Context, apply func(*sql.Tx) error) error {
	return inTransaction(ctx, s.db, &sql.TxOptions{Isolation: sql.LevelReadCommitted}, apply)
}

func (s *ServerStore) putUpstream(ctx context.Context, tx *sql.Tx, namespace string, u gateway.Upstream) error {
	insert := func() error {
		if s.driver == "mysql" {
			return mysqlgen.New(tx).InsertUpstream(ctx, mysqlgen.InsertUpstreamParams{Namespace: namespace, ID: u.ID, Protocol: string(u.Protocol), Endpoint: u.Endpoint})
		}
		return postgresgen.New(tx).InsertUpstream(ctx, postgresgen.InsertUpstreamParams{Namespace: namespace, ID: u.ID, Protocol: string(u.Protocol), Endpoint: u.Endpoint})
	}
	lock := func() (string, error) {
		if s.driver == "mysql" {
			return mysqlgen.New(tx).LockUpstream(ctx, mysqlgen.LockUpstreamParams{Namespace: namespace, ID: u.ID})
		}
		return postgresgen.New(tx).LockUpstream(ctx, postgresgen.LockUpstreamParams{Namespace: namespace, ID: u.ID})
	}
	update := func() error {
		if s.driver == "mysql" {
			return mysqlgen.New(tx).UpdateUpstream(ctx, mysqlgen.UpdateUpstreamParams{Endpoint: u.Endpoint, Namespace: namespace, ID: u.ID})
		}
		return postgresgen.New(tx).UpdateUpstream(ctx, postgresgen.UpdateUpstreamParams{Endpoint: u.Endpoint, Namespace: namespace, ID: u.ID})
	}
	if err := insert(); err != nil {
		return err
	}
	protocol, err := lock()
	if err != nil {
		return err
	}
	if gateway.Protocol(protocol) != u.Protocol {
		return gateway.ErrConflict
	}
	if err := update(); err != nil {
		return err
	}
	if u.Protocol != gateway.A2A {
		return nil
	}
	if s.driver == "mysql" {
		return mysqlgen.New(tx).DeleteCard(ctx, mysqlgen.DeleteCardParams{Namespace: namespace, UpstreamID: u.ID})
	}
	return postgresgen.New(tx).DeleteCard(ctx, postgresgen.DeleteCardParams{Namespace: namespace, UpstreamID: u.ID})
}

func (s *ServerStore) PutUpstream(ctx context.Context, namespace string, u gateway.Upstream) error {
	return s.transact(ctx, func(tx *sql.Tx) error { return s.putUpstream(ctx, tx, namespace, u) })
}

func (s *ServerStore) RegisterA2AInterface(ctx context.Context, namespace, id, endpoint string, streaming, push bool) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		if err := s.putUpstream(ctx, tx, namespace, gateway.Upstream{ID: id, Protocol: gateway.A2A, Endpoint: endpoint}); err != nil {
			return err
		}
		if s.driver == "mysql" {
			return mysqlgen.New(tx).InsertCard(ctx, mysqlgen.InsertCardParams{Namespace: namespace, UpstreamID: id, Streaming: flag(streaming), Push: flag(push)})
		}
		return postgresgen.New(tx).InsertCard(ctx, postgresgen.InsertCardParams{Namespace: namespace, UpstreamID: id, Streaming: flag(streaming), Push: flag(push)})
	})
}

func (s *ServerStore) PutCapability(ctx context.Context, namespace string, c gateway.Capability) error {
	family := "tool"
	if c.Protocol == gateway.A2A && c.Command == nil {
		family = "a2a"
	}
	return s.transact(ctx, func(tx *sql.Tx) error {
		// The shared ID lock also serializes the first registration of either family.
		reserve := func() error {
			if s.driver == "mysql" {
				return mysqlgen.New(tx).InsertCapabilityName(ctx, mysqlgen.InsertCapabilityNameParams{Namespace: namespace, ID: c.ID, Family: family})
			}
			return postgresgen.New(tx).InsertCapabilityName(ctx, postgresgen.InsertCapabilityNameParams{Namespace: namespace, ID: c.ID, Family: family})
		}
		lock := func() (string, error) {
			if s.driver == "mysql" {
				return mysqlgen.New(tx).LockCapabilityName(ctx, mysqlgen.LockCapabilityNameParams{Namespace: namespace, ID: c.ID})
			}
			return postgresgen.New(tx).LockCapabilityName(ctx, postgresgen.LockCapabilityNameParams{Namespace: namespace, ID: c.ID})
		}
		if err := reserve(); err != nil {
			return err
		}
		existing, err := lock()
		if err != nil {
			return err
		}
		if existing != family {
			return gateway.ErrConflict
		}
		if family == "a2a" {
			return s.putAgent(ctx, tx, namespace, c)
		}
		return s.putTool(ctx, tx, namespace, c)
	})
}

func (s *ServerStore) putAgent(ctx context.Context, tx *sql.Tx, namespace string, c gateway.Capability) error {
	read := func() (upstream, protocol, tool string, err error) {
		if s.driver == "mysql" {
			r, err := mysqlgen.New(tx).ReadAgentRoute(ctx, mysqlgen.ReadAgentRouteParams{Namespace: namespace, ID: c.ID})
			return r.UpstreamID, r.Protocol, r.UpstreamTool, err
		}
		r, err := postgresgen.New(tx).ReadAgentRoute(ctx, postgresgen.ReadAgentRouteParams{Namespace: namespace, ID: c.ID})
		return r.UpstreamID, r.Protocol, r.UpstreamTool, err
	}
	upstream, protocol, tool, err := read()
	if errors.Is(err, sql.ErrNoRows) {
		if s.driver == "mysql" {
			return foreignKeyError(mysqlgen.New(tx).InsertAgent(ctx, mysqlgen.InsertAgentParams{Namespace: namespace, ID: c.ID, Protocol: string(c.Protocol), UpstreamID: c.UpstreamID, UpstreamTool: c.UpstreamTool, Permission: c.Permission, Description: c.Description}))
		}
		return foreignKeyError(postgresgen.New(tx).InsertAgent(ctx, postgresgen.InsertAgentParams{Namespace: namespace, ID: c.ID, Protocol: string(c.Protocol), UpstreamID: c.UpstreamID, UpstreamTool: c.UpstreamTool, Permission: c.Permission, Description: []byte(c.Description)}))
	}
	if err != nil {
		return err
	}
	if upstream != c.UpstreamID || gateway.Protocol(protocol) != c.Protocol || tool != c.UpstreamTool {
		return gateway.ErrConflict
	}
	if s.driver == "mysql" {
		return mysqlgen.New(tx).UpdateAgent(ctx, mysqlgen.UpdateAgentParams{Permission: c.Permission, Description: c.Description, Namespace: namespace, ID: c.ID})
	}
	return postgresgen.New(tx).UpdateAgent(ctx, postgresgen.UpdateAgentParams{Permission: c.Permission, Description: []byte(c.Description), Namespace: namespace, ID: c.ID})
}

func (s *ServerStore) putTool(ctx context.Context, tx *sql.Tx, namespace string, c gateway.Capability) error {
	var target gateway.CommandTarget
	var peer, protocol sql.NullString
	if c.Command != nil {
		target = *c.Command
	} else {
		peer, protocol = present(c.UpstreamID), present(string(c.Protocol))
	}
	requested := mysqlgen.ReadToolRow{UpstreamID: c.UpstreamID, Protocol: string(c.Protocol), UpstreamTool: c.UpstreamTool, CommandID: target.ID, CommandRevision: target.Revision, InputSchema: c.InputSchema, OutputSchema: c.OutputSchema, Permission: c.Permission, Description: c.Description}
	read := func() (mysqlgen.ReadToolRow, error) {
		if s.driver == "mysql" {
			return mysqlgen.New(tx).ReadTool(ctx, mysqlgen.ReadToolParams{Namespace: namespace, ID: c.ID, PublicRevision: c.Revision})
		}
		r, err := postgresgen.New(tx).ReadTool(ctx, postgresgen.ReadToolParams{Namespace: namespace, ID: c.ID, PublicRevision: c.Revision})
		return mysqlgen.ReadToolRow{UpstreamID: r.UpstreamID, Protocol: r.Protocol, UpstreamTool: r.UpstreamTool, CommandID: r.CommandID, CommandRevision: r.CommandRevision, InputSchema: r.InputSchema, OutputSchema: r.OutputSchema, Permission: r.Permission, Description: string(r.Description)}, err
	}
	current, err := read()
	if errors.Is(err, sql.ErrNoRows) {
		if s.driver == "mysql" {
			return foreignKeyError(mysqlgen.New(tx).InsertTool(ctx, mysqlgen.InsertToolParams{Namespace: namespace, ID: c.ID, PublicRevision: c.Revision, UpstreamID: peer, Protocol: protocol, UpstreamTool: c.UpstreamTool, CommandID: target.ID, CommandRevision: target.Revision, Permission: c.Permission, Description: c.Description, InputSchema: c.InputSchema, OutputSchema: c.OutputSchema}))
		}
		return foreignKeyError(postgresgen.New(tx).InsertTool(ctx, postgresgen.InsertToolParams{Namespace: namespace, ID: c.ID, PublicRevision: c.Revision, UpstreamID: peer, Protocol: protocol, UpstreamTool: c.UpstreamTool, CommandID: target.ID, CommandRevision: target.Revision, Permission: c.Permission, Description: []byte(c.Description), InputSchema: c.InputSchema, OutputSchema: c.OutputSchema}))
	}
	if err != nil {
		return err
	}
	sameMetadata := current.Permission == c.Permission && current.Description == c.Description
	current.Permission, current.Description = c.Permission, c.Description
	if current != requested || c.Revision != "" && !sameMetadata {
		return gateway.ErrConflict
	}
	if sameMetadata {
		return nil
	}
	if s.driver == "mysql" {
		return mysqlgen.New(tx).UpdateTool(ctx, mysqlgen.UpdateToolParams{Permission: c.Permission, Description: c.Description, Namespace: namespace, ID: c.ID})
	}
	return postgresgen.New(tx).UpdateTool(ctx, postgresgen.UpdateToolParams{Permission: c.Permission, Description: []byte(c.Description), Namespace: namespace, ID: c.ID})
}

func (s *ServerStore) SetGrant(ctx context.Context, namespace string, g gateway.Grant, allowed bool) error {
	if allowed {
		if s.driver == "mysql" {
			return mysqlgen.New(s.db).InsertGrant(ctx, mysqlgen.InsertGrantParams{Namespace: namespace, Kind: string(g.Kind), Subject: g.SubjectID, Permission: g.Permission})
		}
		return postgresgen.New(s.db).InsertGrant(ctx, postgresgen.InsertGrantParams{Namespace: namespace, Kind: string(g.Kind), Subject: g.SubjectID, Permission: g.Permission})
	}
	if s.driver == "mysql" {
		return mysqlgen.New(s.db).DeleteGrant(ctx, mysqlgen.DeleteGrantParams{Namespace: namespace, Kind: string(g.Kind), Subject: g.SubjectID, Permission: g.Permission})
	}
	return postgresgen.New(s.db).DeleteGrant(ctx, postgresgen.DeleteGrantParams{Namespace: namespace, Kind: string(g.Kind), Subject: g.SubjectID, Permission: g.Permission})
}

func (s *ServerStore) PutVirtualServer(ctx context.Context, namespace string, v gateway.VirtualServer) error {
	return s.WriteVirtualServer(ctx, namespace, v, nil)
}

func (s *ServerStore) WriteVirtualServer(ctx context.Context, namespace string, v gateway.VirtualServer, tag *string) error {
	return s.writeVirtualServer(ctx, namespace, v, tag, true, nil)
}

func (s *ServerStore) WriteDirectPublication(ctx context.Context, namespace string, v gateway.VirtualServer, tag *string, approve gateway.CommandApproval) error {
	return s.writeVirtualServer(ctx, namespace, v, tag, false, approve)
}

func (s *ServerStore) writeVirtualServer(ctx context.Context, namespace string, v gateway.VirtualServer, tag *string, allowCommands bool, approve gateway.CommandApproval) error {
	return s.transact(ctx, func(tx *sql.Tx) error {
		ensure := func() error {
			if s.driver == "mysql" {
				return mysqlgen.New(tx).EnsureVirtualServer(ctx, mysqlgen.EnsureVirtualServerParams{Namespace: namespace, ID: v.ID})
			}
			return postgresgen.New(tx).EnsureVirtualServer(ctx, postgresgen.EnsureVirtualServerParams{Namespace: namespace, ID: v.ID})
		}
		create := func() error {
			if s.driver == "mysql" {
				return mysqlgen.New(tx).CreateVirtualServer(ctx, mysqlgen.CreateVirtualServerParams{Namespace: namespace, ID: v.ID})
			}
			return postgresgen.New(tx).CreateVirtualServer(ctx, postgresgen.CreateVirtualServerParams{Namespace: namespace, ID: v.ID})
		}
		lock := func() error {
			if s.driver == "mysql" {
				_, err := mysqlgen.New(tx).LockVirtualServer(ctx, mysqlgen.LockVirtualServerParams{Namespace: namespace, ID: v.ID})
				return err
			}
			_, err := postgresgen.New(tx).LockVirtualServer(ctx, postgresgen.LockVirtualServerParams{Namespace: namespace, ID: v.ID})
			return err
		}
		remove := func() error {
			if s.driver == "mysql" {
				return mysqlgen.New(tx).DeletePublication(ctx, mysqlgen.DeletePublicationParams{Namespace: namespace, ServerID: v.ID})
			}
			return postgresgen.New(tx).DeletePublication(ctx, postgresgen.DeletePublicationParams{Namespace: namespace, ServerID: v.ID})
		}
		bind := func(b gateway.ToolBinding) (sql.Result, error) {
			allowed, err := allowCommandPublication(ctx, tx, s.driver, namespace, b, allowCommands, approve)
			if err != nil {
				return nil, err
			}
			if s.driver == "mysql" {
				return mysqlgen.New(tx).BindVirtualTool(ctx, mysqlgen.BindVirtualToolParams{ServerID: v.ID, Alias: b.Alias, Namespace: namespace, CapabilityID: b.CapabilityID, PublicRevision: b.Revision, AllowCommands: allowed})
			}
			return postgresgen.New(tx).BindVirtualTool(ctx, postgresgen.BindVirtualToolParams{ServerID: v.ID, Alias: b.Alias, Namespace: namespace, CapabilityID: b.CapabilityID, PublicRevision: b.Revision, AllowCommands: allowed})
		}
		switch {
		case tag == nil:
			if err := ensure(); err != nil {
				return err
			}
		case *tag == "":
			if err := create(); err != nil {
				if serverdb.IsUniqueViolation(err) {
					return gateway.ErrConflict
				}
				return err
			}
		}
		if tag == nil || *tag != "" {
			if err := lock(); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return gateway.ErrStalePublication
				}
				return err
			}
		}
		if tag != nil && *tag != "" {
			if err := matchPublication(ctx, tx, s.driver, namespace, v.ID, *tag); err != nil {
				return err
			}
		}
		if err := remove(); err != nil {
			return err
		}
		for _, b := range v.Tools {
			result, err := bind(b)
			if err := requireChange(result, foreignKeyError(err), gateway.ErrNotFound); err != nil {
				return fmt.Errorf("bind virtual tool %q: %w", b.Alias, err)
			}
		}
		return nil
	})
}

// Frame the pair before hashing its arbitrarily long keys. A replay must also
// match the original bytes and caller, not just the digest.
func pairHash(a, b string) []byte {
	h := sha256.New()
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(a)))
	_, _ = h.Write(n[:])
	_, _ = h.Write([]byte(a))
	_, _ = h.Write([]byte(b))
	return h.Sum(nil)
}

func (s *ServerStore) BindA2ATask(ctx context.Context, p identity.Actor, capabilityID, key string, r gateway.A2ATaskRoute) (string, error) {
	var handle string
	err := s.transact(ctx, func(tx *sql.Tx) error {
		lock := func() (string, error) {
			if s.driver == "mysql" {
				return mysqlgen.New(tx).LockA2ARoute(ctx, mysqlgen.LockA2ARouteParams{Namespace: p.Namespace, CapabilityID: capabilityID, Kind: string(p.Kind), Subject: p.SubjectID})
			}
			return postgresgen.New(tx).LockA2ARoute(ctx, postgresgen.LockA2ARouteParams{Namespace: p.Namespace, CapabilityID: capabilityID, Kind: string(p.Kind), Subject: p.SubjectID})
		}
		endpoint, err := lock()
		if err != nil {
			return classifyLookup(err)
		}
		if endpoint != r.Endpoint {
			return gateway.ErrUpstream
		}
		hash := pairHash(key, r.UpstreamID)
		if s.driver == "mysql" {
			if err := mysqlgen.New(tx).InsertA2ATask(ctx, mysqlgen.InsertA2ATaskParams{ID: rand.Text(), UpstreamTaskHash: hash, Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, CapabilityID: capabilityID, Endpoint: r.Endpoint, EndpointKey: key, UpstreamID: r.UpstreamID, ContextID: r.ContextID}); err != nil {
				return err
			}
			handle, err = mysqlgen.New(tx).FindA2ATask(ctx, mysqlgen.FindA2ATaskParams{UpstreamTaskHash: hash, Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, CapabilityID: capabilityID, Endpoint: r.Endpoint, EndpointKey: key, UpstreamID: r.UpstreamID, ContextID: r.ContextID})
		} else {
			if err := postgresgen.New(tx).InsertA2ATask(ctx, postgresgen.InsertA2ATaskParams{ID: []byte(rand.Text()), UpstreamTaskHash: hash, Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, CapabilityID: capabilityID, Endpoint: r.Endpoint, EndpointKey: key, UpstreamID: []byte(r.UpstreamID), ContextID: []byte(r.ContextID)}); err != nil {
				return err
			}
			var id []byte
			id, err = postgresgen.New(tx).FindA2ATask(ctx, postgresgen.FindA2ATaskParams{UpstreamTaskHash: hash, Namespace: p.Namespace, Kind: string(p.Kind), Subject: p.SubjectID, CapabilityID: capabilityID, Endpoint: r.Endpoint, EndpointKey: key, UpstreamID: []byte(r.UpstreamID), ContextID: []byte(r.ContextID)})
			handle = string(id)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return gateway.ErrUpstream
		}
		return err
	})
	if err != nil {
		return "", err
	}
	return handle, nil
}
