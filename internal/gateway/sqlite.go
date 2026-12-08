package gateway

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const legacySchema = `
CREATE TABLE IF NOT EXISTS gateway_upstreams (
    tenant TEXT NOT NULL,
    id TEXT NOT NULL,
    protocol TEXT NOT NULL CHECK (protocol IN ('mcp', 'a2a')),
    endpoint TEXT NOT NULL,
    PRIMARY KEY (tenant, id),
    UNIQUE (tenant, id, protocol)
);
CREATE TABLE IF NOT EXISTS gateway_capabilities (
    tenant TEXT NOT NULL,
    id TEXT NOT NULL,
    upstream_id TEXT NOT NULL,
    protocol TEXT NOT NULL,
    upstream_tool TEXT NOT NULL,
    permission TEXT NOT NULL,
    description TEXT NOT NULL,
    PRIMARY KEY (tenant, id),
    FOREIGN KEY (tenant, upstream_id, protocol) REFERENCES gateway_upstreams(tenant, id, protocol)
);
CREATE TABLE IF NOT EXISTS gateway_grants (
    tenant TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    permission TEXT NOT NULL,
    PRIMARY KEY (tenant, kind, subject, permission)
);
CREATE INDEX IF NOT EXISTS gateway_capabilities_permission ON gateway_capabilities(tenant, permission);
CREATE TABLE IF NOT EXISTS gateway_virtual_servers (
    tenant TEXT NOT NULL,
    id TEXT NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE TABLE IF NOT EXISTS gateway_tool_bindings (
    tenant TEXT NOT NULL,
    server_id TEXT NOT NULL,
    alias TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    PRIMARY KEY (tenant, server_id, alias),
    FOREIGN KEY (tenant, server_id) REFERENCES gateway_virtual_servers(tenant, id),
    FOREIGN KEY (tenant, capability_id) REFERENCES gateway_capabilities(tenant, id)
);
CREATE TABLE IF NOT EXISTS gateway_a2a_tasks (
    id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    endpoint_key TEXT NOT NULL,
    upstream_id TEXT NOT NULL,
    context_id TEXT NOT NULL,
    UNIQUE (endpoint_key, upstream_id),
    FOREIGN KEY (tenant, capability_id) REFERENCES gateway_capabilities(tenant, id)
);
CREATE TABLE IF NOT EXISTS gateway_command_capabilities (
    tenant TEXT NOT NULL,
    id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    revision TEXT NOT NULL,
    permission TEXT NOT NULL,
    description TEXT NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE INDEX IF NOT EXISTS gateway_command_capabilities_permission ON gateway_command_capabilities(tenant, permission);
CREATE TABLE IF NOT EXISTS gateway_command_bindings (
    tenant TEXT NOT NULL,
    server_id TEXT NOT NULL,
    alias TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    PRIMARY KEY (tenant, server_id, alias),
    FOREIGN KEY (tenant, server_id) REFERENCES gateway_virtual_servers(tenant, id),
    FOREIGN KEY (tenant, capability_id) REFERENCES gateway_command_capabilities(tenant, id)
);
CREATE VIEW IF NOT EXISTS gateway_all_capabilities AS
SELECT tenant, id, upstream_id, protocol, upstream_tool, permission, description, '' AS command_id, '' AS revision
FROM gateway_capabilities
UNION ALL
SELECT tenant, id, '', '', '', permission, description, command_id, revision
FROM gateway_command_capabilities;
CREATE VIEW IF NOT EXISTS gateway_all_tool_bindings AS
SELECT tenant, server_id, alias, capability_id FROM gateway_tool_bindings
UNION ALL
SELECT tenant, server_id, alias, capability_id FROM gateway_command_bindings;
`

// The empty public revision is the existing, unversioned registration. Never
// infer it from an executable revision or move an alias to the newest revision.
const revisionMigration = `
CREATE TABLE gateway_tool_revisions (
    tenant TEXT NOT NULL, id TEXT NOT NULL, public_revision TEXT NOT NULL,
    upstream_id TEXT, protocol TEXT, upstream_tool TEXT NOT NULL,
    command_id TEXT NOT NULL, command_revision TEXT NOT NULL,
    permission TEXT NOT NULL, description TEXT NOT NULL,
    input_schema TEXT NOT NULL, output_schema TEXT NOT NULL,
    PRIMARY KEY (tenant, id, public_revision),
    FOREIGN KEY (tenant, upstream_id, protocol) REFERENCES gateway_upstreams(tenant, id, protocol),
    CHECK ((command_id <> '' AND upstream_id IS NULL AND protocol IS NULL)
        OR (command_id = '' AND upstream_id IS NOT NULL AND protocol = 'mcp'))
);
CREATE INDEX gateway_tool_revision_grant ON gateway_tool_revisions(tenant, permission);
CREATE TABLE gateway_publications (
    tenant TEXT NOT NULL, server_id TEXT NOT NULL, alias TEXT NOT NULL,
    capability_id TEXT NOT NULL, public_revision TEXT NOT NULL,
    PRIMARY KEY (tenant, server_id, alias),
    FOREIGN KEY (tenant, server_id) REFERENCES gateway_virtual_servers(tenant, id),
    FOREIGN KEY (tenant, capability_id, public_revision) REFERENCES gateway_tool_revisions(tenant, id, public_revision)
);
INSERT INTO gateway_tool_revisions
SELECT tenant, id, '', NULLIF(upstream_id,''), NULLIF(protocol,''), upstream_tool, command_id, revision,
       permission, description, '', '' FROM gateway_all_capabilities WHERE protocol <> 'a2a';
INSERT INTO gateway_publications SELECT *, '' FROM gateway_all_tool_bindings;
DROP VIEW gateway_all_tool_bindings;
DROP VIEW gateway_all_capabilities;
DROP TABLE gateway_tool_bindings;
DROP TABLE gateway_command_bindings;
DROP TABLE gateway_command_capabilities;
DELETE FROM gateway_capabilities WHERE protocol = 'mcp';
`

type SQLiteStore struct {
	registryReader
}

func OpenSQLite(ctx context.Context, path string) (*SQLiteStore, error) {
	if path == "" || path == ":memory:" {
		return nil, fmt.Errorf("%w: gateway SQLite requires a database file", ErrInvalid)
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve gateway database path: %w", err)
	}
	u := url.URL{Path: filepath.ToSlash(abs)}
	db, err := sql.Open("sqlite", "file:"+u.EscapedPath()+"?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("open gateway database: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := initializeSQLite(ctx, db); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &SQLiteStore{registryReader{db: db}}, nil
}

func initializeSQLite(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `PRAGMA journal_mode = WAL`); err != nil {
		return fmt.Errorf("enable WAL for gateway database: %w", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin gateway schema transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var migrated bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='gateway_tool_revisions')`).Scan(&migrated); err != nil {
		return err
	}
	if !migrated {
		if _, err := tx.ExecContext(ctx, legacySchema+revisionMigration); err != nil {
			return fmt.Errorf("migrate gateway registry: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, a2aSchema); err != nil {
		return fmt.Errorf("create A2A schema: %w", err)
	}
	return tx.Commit()
}

const putUpstreamSQL = `INSERT INTO gateway_upstreams(tenant, id, protocol, endpoint) VALUES (?, ?, ?, ?)
ON CONFLICT(tenant, id) DO UPDATE SET endpoint = excluded.endpoint
WHERE protocol = excluded.protocol`

func (s *SQLiteStore) PutUpstream(ctx context.Context, tenant string, upstream Upstream) error {
	res, err := s.db.ExecContext(ctx, putUpstreamSQL, tenant, upstream.ID, upstream.Protocol, upstream.Endpoint)
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) PutCapability(ctx context.Context, tenant string, c Capability) error {
	if c.Command != nil || c.Protocol == MCP {
		return s.putToolRevision(ctx, tenant, c)
	}
	res, err := s.db.ExecContext(ctx, `
INSERT INTO gateway_capabilities(tenant, id, upstream_id, protocol, upstream_tool, permission, description)
SELECT ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (
    SELECT 1 FROM gateway_tool_revisions WHERE tenant = ? AND id = ?
)
ON CONFLICT(tenant, id) DO UPDATE SET permission = excluded.permission, description = excluded.description
WHERE upstream_id = excluded.upstream_id AND protocol = excluded.protocol AND upstream_tool = excluded.upstream_tool`,
		tenant, c.ID, c.UpstreamID, c.Protocol, c.UpstreamTool, c.Permission, c.Description, tenant, c.ID)
	var sqlErr *sqlite.Error
	if errors.As(err, &sqlErr) && sqlErr.Code() == sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY {
		return fmt.Errorf("%w: upstream with matching protocol is not configured", ErrNotFound)
	}
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) putToolRevision(ctx context.Context, tenant string, c Capability) error {
	var target CommandTarget
	if c.Command != nil {
		target = *c.Command
	}
	res, err := s.db.ExecContext(ctx, `
INSERT INTO gateway_tool_revisions(tenant,id,public_revision,upstream_id,protocol,upstream_tool,command_id,command_revision,permission,description,input_schema,output_schema)
SELECT ?,?,?,NULLIF(?,''),NULLIF(?,''),?,?,?,?,?,?,? WHERE NOT EXISTS (
    SELECT 1 FROM gateway_capabilities WHERE tenant=? AND id=?
)
ON CONFLICT(tenant,id,public_revision) DO UPDATE SET description=excluded.description, permission=excluded.permission
WHERE upstream_id IS excluded.upstream_id AND protocol IS excluded.protocol AND upstream_tool=excluded.upstream_tool
  AND command_id=excluded.command_id AND command_revision=excluded.command_revision
  AND input_schema=excluded.input_schema AND output_schema=excluded.output_schema
  AND (public_revision='' OR (permission=excluded.permission AND description=excluded.description))`,
		tenant, c.ID, c.Revision, c.UpstreamID, c.Protocol, c.UpstreamTool, target.ID, target.Revision,
		c.Permission, c.Description, c.InputSchema, c.OutputSchema, tenant, c.ID)
	var sqlErr *sqlite.Error
	if errors.As(err, &sqlErr) && sqlErr.Code() == sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY {
		return ErrNotFound
	}
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) SetGrant(ctx context.Context, tenant string, grant Grant, allowed bool) error {
	if allowed {
		_, err := s.db.ExecContext(ctx, `INSERT INTO gateway_grants(tenant, kind, subject, permission)
VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, tenant, grant.Kind, grant.SubjectID, grant.Permission)
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM gateway_grants WHERE tenant = ? AND kind = ? AND subject = ? AND permission = ?`,
		tenant, grant.Kind, grant.SubjectID, grant.Permission)
	return err
}

func (s *SQLiteStore) PutVirtualServer(ctx context.Context, tenant string, server VirtualServer) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO gateway_virtual_servers(tenant, id) VALUES (?, ?) ON CONFLICT DO NOTHING`, tenant, server.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM gateway_publications WHERE tenant = ? AND server_id = ?`, tenant, server.ID); err != nil {
		return err
	}
	for _, binding := range server.Tools {
		res, err := tx.ExecContext(ctx, `INSERT INTO gateway_publications(tenant,server_id,alias,capability_id,public_revision)
SELECT tenant, ?, ?, id, public_revision FROM gateway_tool_revisions WHERE tenant=? AND id=? AND public_revision=?`,
			server.ID, binding.Alias, tenant, binding.CapabilityID, binding.Revision)
		if err := requireChange(res, err, ErrNotFound); err != nil {
			return fmt.Errorf("bind virtual tool %q: %w", binding.Alias, err)
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) BindA2ATask(ctx context.Context, p identity.Principal, capabilityID, key string, route A2ATaskRoute) (string, error) {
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
