package gateway

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const sqlitePublishedRevisionIndex = `CREATE INDEX gateway_published_revision
    ON gateway_publications(namespace, capability_id, public_revision)`

const sqliteSchema = `
CREATE TABLE IF NOT EXISTS gateway_upstreams (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    protocol TEXT NOT NULL CHECK (protocol IN ('mcp', 'a2a')),
    endpoint TEXT NOT NULL,
    PRIMARY KEY (namespace, id),
    UNIQUE (namespace, id, protocol)
);
CREATE TABLE IF NOT EXISTS gateway_capabilities (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    upstream_id TEXT NOT NULL,
    protocol TEXT NOT NULL CHECK (protocol = 'a2a'),
    upstream_tool TEXT NOT NULL,
    permission TEXT NOT NULL,
    description TEXT NOT NULL,
    PRIMARY KEY (namespace, id),
    FOREIGN KEY (namespace, upstream_id, protocol) REFERENCES gateway_upstreams(namespace, id, protocol)
);
CREATE TABLE IF NOT EXISTS gateway_grants (
    namespace TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    permission TEXT NOT NULL,
    PRIMARY KEY (namespace, kind, subject, permission)
);
CREATE INDEX IF NOT EXISTS gateway_capabilities_permission ON gateway_capabilities(namespace, permission);
CREATE TABLE IF NOT EXISTS gateway_virtual_servers (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    PRIMARY KEY (namespace, id)
);
CREATE TABLE IF NOT EXISTS gateway_a2a_tasks (
    id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    endpoint_key TEXT NOT NULL,
    upstream_id TEXT NOT NULL,
    context_id TEXT NOT NULL,
    UNIQUE (endpoint_key, upstream_id),
    FOREIGN KEY (namespace, capability_id) REFERENCES gateway_capabilities(namespace, id)
);
CREATE TABLE gateway_tool_revisions (
    namespace TEXT NOT NULL, id TEXT NOT NULL, public_revision TEXT NOT NULL,
    upstream_id TEXT, protocol TEXT, upstream_tool TEXT NOT NULL,
    command_id TEXT NOT NULL, command_revision TEXT NOT NULL,
    permission TEXT NOT NULL, description TEXT NOT NULL,
    input_schema TEXT NOT NULL, output_schema TEXT NOT NULL,
    PRIMARY KEY (namespace, id, public_revision),
    FOREIGN KEY (namespace, upstream_id, protocol) REFERENCES gateway_upstreams(namespace, id, protocol),
    CHECK ((command_id <> '' AND upstream_id IS NULL AND protocol IS NULL)
        OR (command_id = '' AND upstream_id IS NOT NULL AND protocol IS NOT NULL AND protocol = 'mcp'))
);
CREATE INDEX gateway_tool_revision_grant ON gateway_tool_revisions(namespace, permission);
CREATE TABLE gateway_publications (
    namespace TEXT NOT NULL, server_id TEXT NOT NULL, alias TEXT NOT NULL,
    capability_id TEXT NOT NULL, public_revision TEXT NOT NULL,
    PRIMARY KEY (namespace, server_id, alias),
    FOREIGN KEY (namespace, server_id) REFERENCES gateway_virtual_servers(namespace, id),
    FOREIGN KEY (namespace, capability_id, public_revision) REFERENCES gateway_tool_revisions(namespace, id, public_revision)
);
` + sqlitePublishedRevisionIndex + `;`

type SQLiteStore struct {
	registryReader
}

func OpenSQLite(ctx context.Context, path string) (*SQLiteStore, error) {
	if path == "" || path == ":memory:" {
		return nil, fmt.Errorf("%w: gateway SQLite requires a database file", ErrInvalid)
	}
	db, err := schemainit.OpenSQLite(ctx, path, "gateway", sqliteSchema+a2aSchema+a2aPushSchema)
	if err != nil {
		return nil, err
	}
	if err := ensureSQLitePublishedRevisionIndex(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("prepare gateway publication index: %w", err), db.Close())
	}
	if err := ensureSQLiteGrantPageIndex(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("prepare gateway grant index: %w", err), db.Close())
	}
	return &SQLiteStore{registryReader{db: db}}, nil
}

func ensureSQLitePublishedRevisionIndex(ctx context.Context, db *sql.DB) error {
	found, err := inspectSQLitePublishedRevisionIndex(ctx, db)
	if found || err != nil {
		return err
	}

	// The role's SQLite pool starts write transactions with BEGIN IMMEDIATE.
	// Another opener may have installed the index since the first check.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	found, err = inspectSQLitePublishedRevisionIndex(ctx, tx)
	if err != nil {
		return err
	}
	if !found {
		if _, err := tx.ExecContext(ctx, sqlitePublishedRevisionIndex); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func inspectSQLitePublishedRevisionIndex(ctx context.Context, conn schemainit.Conn) (bool, error) {
	var found, matches bool
	err := conn.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1 FROM main.sqlite_schema WHERE type='index' AND name='gateway_published_revision' COLLATE NOCASE
), EXISTS (
    SELECT 1 FROM pragma_index_list('gateway_publications', 'main') i
    WHERE i.name='gateway_published_revision' COLLATE NOCASE AND i."unique"=0 AND i.partial=0
      AND (SELECT group_concat(COALESCE(name || ':' || upper(coll) || ':' || "desc", '?'), ',' ORDER BY seqno)
           FROM pragma_index_xinfo(i.name, 'main') WHERE "key"=1)
          = 'namespace:BINARY:0,capability_id:BINARY:0,public_revision:BINARY:0'
)`).Scan(&found, &matches)
	if err == nil && found && !matches {
		err = fmt.Errorf("%w: unexpected gateway_published_revision definition", schemainit.ErrIncompatible)
	}
	return found, err
}

const putUpstreamSQL = `INSERT INTO gateway_upstreams(namespace, id, protocol, endpoint) VALUES (?, ?, ?, ?)
ON CONFLICT(namespace, id) DO UPDATE SET endpoint = excluded.endpoint
WHERE protocol = excluded.protocol`

func (s *SQLiteStore) PutUpstream(ctx context.Context, namespace string, upstream Upstream) error {
	res, err := s.db.ExecContext(ctx, putUpstreamSQL, namespace, upstream.ID, upstream.Protocol, upstream.Endpoint)
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) PutCapability(ctx context.Context, namespace string, c Capability) error {
	if c.Command != nil || c.Protocol == MCP {
		return s.putToolRevision(ctx, namespace, c)
	}
	res, err := s.db.ExecContext(ctx, `
INSERT INTO gateway_capabilities(namespace, id, upstream_id, protocol, upstream_tool, permission, description)
SELECT ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (
    SELECT 1 FROM gateway_tool_revisions WHERE namespace = ? AND id = ?
)
ON CONFLICT(namespace, id) DO UPDATE SET permission = excluded.permission, description = excluded.description
WHERE upstream_id = excluded.upstream_id AND protocol = excluded.protocol AND upstream_tool = excluded.upstream_tool`,
		namespace, c.ID, c.UpstreamID, c.Protocol, c.UpstreamTool, c.Permission, c.Description, namespace, c.ID)
	var sqlErr *sqlite.Error
	if errors.As(err, &sqlErr) && sqlErr.Code() == sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY {
		return fmt.Errorf("%w: upstream with matching protocol is not configured", ErrNotFound)
	}
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) putToolRevision(ctx context.Context, namespace string, c Capability) error {
	var target CommandTarget
	if c.Command != nil {
		target = *c.Command
	}
	res, err := s.db.ExecContext(ctx, `
INSERT INTO gateway_tool_revisions(namespace,id,public_revision,upstream_id,protocol,upstream_tool,command_id,command_revision,permission,description,input_schema,output_schema)
SELECT ?,?,?,NULLIF(?,''),NULLIF(?,''),?,?,?,?,?,?,? WHERE NOT EXISTS (
    SELECT 1 FROM gateway_capabilities WHERE namespace=? AND id=?
)
ON CONFLICT(namespace,id,public_revision) DO UPDATE SET description=excluded.description, permission=excluded.permission
WHERE upstream_id IS excluded.upstream_id AND protocol IS excluded.protocol AND upstream_tool=excluded.upstream_tool
  AND command_id=excluded.command_id AND command_revision=excluded.command_revision
  AND input_schema=excluded.input_schema AND output_schema=excluded.output_schema
  AND (public_revision='' OR (permission=excluded.permission AND description=excluded.description))`,
		namespace, c.ID, c.Revision, c.UpstreamID, c.Protocol, c.UpstreamTool, target.ID, target.Revision,
		c.Permission, c.Description, c.InputSchema, c.OutputSchema, namespace, c.ID)
	var sqlErr *sqlite.Error
	if errors.As(err, &sqlErr) && sqlErr.Code() == sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY {
		return ErrNotFound
	}
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) SetGrant(ctx context.Context, namespace string, grant Grant, allowed bool) error {
	if allowed {
		_, err := s.db.ExecContext(ctx, `INSERT INTO gateway_grants(namespace, kind, subject, permission)
VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, namespace, grant.Kind, grant.SubjectID, grant.Permission)
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM gateway_grants WHERE namespace = ? AND kind = ? AND subject = ? AND permission = ?`,
		namespace, grant.Kind, grant.SubjectID, grant.Permission)
	return err
}

func (s *SQLiteStore) PutVirtualServer(ctx context.Context, namespace string, server VirtualServer) error {
	return s.WriteVirtualServer(ctx, namespace, server, nil)
}

func (s *SQLiteStore) WriteVirtualServer(ctx context.Context, namespace string, server VirtualServer, expectedTag *string) error {
	return s.writeVirtualServer(ctx, namespace, server, expectedTag, true)
}

func (s *SQLiteStore) writeDirectPublication(ctx context.Context, namespace string, server VirtualServer, expectedTag *string) error {
	return s.writeVirtualServer(ctx, namespace, server, expectedTag, false)
}

func (s *SQLiteStore) writeVirtualServer(ctx context.Context, namespace string, server VirtualServer, expectedTag *string, allowCommands bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if expectedTag == nil || *expectedTag == "" {
		res, err := tx.ExecContext(ctx, `INSERT INTO gateway_virtual_servers(namespace, id) VALUES (?, ?) ON CONFLICT DO NOTHING`, namespace, server.ID)
		if err != nil {
			return err
		}
		if expectedTag != nil {
			if err := requireChange(res, nil, ErrConflict); err != nil {
				return err
			}
		}
	} else if err := matchPublication(ctx, tx.QueryContext, namespace, server.ID, *expectedTag); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM gateway_publications WHERE namespace = ? AND server_id = ?`, namespace, server.ID); err != nil {
		return err
	}
	for _, binding := range server.Tools {
		res, err := tx.ExecContext(ctx, `INSERT INTO gateway_publications(namespace,server_id,alias,capability_id,public_revision)
SELECT namespace, ?, ?, id, public_revision FROM gateway_tool_revisions WHERE namespace=? AND id=? AND public_revision=?
  AND (? OR command_id='')`,
			server.ID, binding.Alias, namespace, binding.CapabilityID, binding.Revision, allowCommands)
		if err := requireChange(res, err, ErrNotFound); err != nil {
			return fmt.Errorf("bind virtual tool %q: %w", binding.Alias, err)
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) BindA2ATask(ctx context.Context, p identity.Actor, capabilityID, key string, route A2ATaskRoute) (string, error) {
	// Keep the denial classification on the same authority snapshot as the
	// conditional write, even if another connection is updating the registry.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	var id string
	err = tx.QueryRowContext(ctx, `
INSERT INTO gateway_a2a_tasks(id, namespace, kind, subject, capability_id, endpoint, endpoint_key, upstream_id, context_id)
SELECT ?, c.namespace, g.kind, g.subject, c.id, u.endpoint, ?, ?, ? `+authorizedA2ARoute+` AND u.endpoint = ?
ON CONFLICT(endpoint_key, upstream_id) DO UPDATE SET id = gateway_a2a_tasks.id
WHERE namespace = excluded.namespace AND kind = excluded.kind AND subject = excluded.subject
  AND capability_id = excluded.capability_id AND endpoint = excluded.endpoint AND context_id = excluded.context_id
RETURNING id`, rand.Text(), key, route.UpstreamID, route.ContextID, p.Namespace, capabilityID, p.Kind, p.SubjectID, route.Endpoint).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		var endpoint string
		err := tx.QueryRowContext(ctx, `SELECT u.endpoint `+authorizedA2ARoute, p.Namespace, capabilityID, p.Kind, p.SubjectID).Scan(&endpoint)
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
