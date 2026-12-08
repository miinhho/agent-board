package gateway

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const schema = `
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
`

type SQLiteStore struct {
	db *sql.DB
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
	return &SQLiteStore{db: db}, nil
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
	if _, err := tx.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("create gateway schema: %w", err)
	}
	return tx.Commit()
}

func (s *SQLiteStore) Close() error { return s.db.Close() }

func (s *SQLiteStore) putUpstream(ctx context.Context, tenant string, upstream Upstream) error {
	res, err := s.db.ExecContext(ctx, `
INSERT INTO gateway_upstreams(tenant, id, protocol, endpoint) VALUES (?, ?, ?, ?)
ON CONFLICT(tenant, id) DO UPDATE SET endpoint = excluded.endpoint
WHERE protocol = excluded.protocol`, tenant, upstream.ID, upstream.Protocol, upstream.Endpoint)
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) putCapability(ctx context.Context, tenant string, c Capability) error {
	res, err := s.db.ExecContext(ctx, `
INSERT INTO gateway_capabilities(tenant, id, upstream_id, protocol, upstream_tool, permission, description)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(tenant, id) DO UPDATE SET permission = excluded.permission, description = excluded.description
WHERE upstream_id = excluded.upstream_id AND protocol = excluded.protocol AND upstream_tool = excluded.upstream_tool`,
		tenant, c.ID, c.UpstreamID, c.Protocol, c.UpstreamTool, c.Permission, c.Description)
	var sqlErr *sqlite.Error
	if errors.As(err, &sqlErr) && sqlErr.Code() == sqlite3.SQLITE_CONSTRAINT_FOREIGNKEY {
		return fmt.Errorf("%w: upstream with matching protocol is not configured", ErrNotFound)
	}
	return requireChange(res, err, ErrConflict)
}

func (s *SQLiteStore) setGrant(ctx context.Context, tenant string, grant Grant, allowed bool) error {
	if allowed {
		_, err := s.db.ExecContext(ctx, `INSERT INTO gateway_grants(tenant, kind, subject, permission)
VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, tenant, grant.Kind, grant.SubjectID, grant.Permission)
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM gateway_grants WHERE tenant = ? AND kind = ? AND subject = ? AND permission = ?`,
		tenant, grant.Kind, grant.SubjectID, grant.Permission)
	return err
}

func (s *SQLiteStore) putVirtualServer(ctx context.Context, tenant string, server VirtualServer) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO gateway_virtual_servers(tenant, id) VALUES (?, ?) ON CONFLICT DO NOTHING`, tenant, server.ID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM gateway_tool_bindings WHERE tenant = ? AND server_id = ?`, tenant, server.ID); err != nil {
		return err
	}
	for _, binding := range server.Tools {
		res, err := tx.ExecContext(ctx, `INSERT INTO gateway_tool_bindings(tenant, server_id, alias, capability_id)
SELECT tenant, ?, ?, id FROM gateway_capabilities WHERE tenant = ? AND id = ? AND protocol = 'mcp'`,
			server.ID, binding.Alias, tenant, binding.CapabilityID)
		if err := requireChange(res, err, ErrNotFound); err != nil {
			return fmt.Errorf("bind virtual tool %q: %w", binding.Alias, err)
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) listUpstreams(ctx context.Context, tenant string) ([]Upstream, error) {
	return queryMany(ctx, s.db, func(rows *sql.Rows, out *Upstream) error {
		return rows.Scan(&out.ID, &out.Protocol, &out.Endpoint)
	}, `SELECT id, protocol, endpoint FROM gateway_upstreams WHERE tenant = ? ORDER BY id`, tenant)
}

func (s *SQLiteStore) listCapabilities(ctx context.Context, p identity.Principal) ([]Capability, error) {
	return queryMany(ctx, s.db, func(rows *sql.Rows, out *Capability) error {
		return rows.Scan(&out.ID, &out.UpstreamID, &out.Protocol, &out.UpstreamTool, &out.Permission, &out.Description)
	}, `SELECT c.id, c.upstream_id, c.protocol, c.upstream_tool, c.permission, c.description
FROM gateway_grants g JOIN gateway_capabilities c ON c.tenant = g.tenant AND c.permission = g.permission
WHERE g.tenant = ? AND g.kind = ? AND g.subject = ? ORDER BY c.id`, p.TenantID, p.Kind, p.SubjectID)
}

func (s *SQLiteStore) listVirtualServers(ctx context.Context, p identity.Principal) ([]string, error) {
	return queryMany(ctx, s.db, func(rows *sql.Rows, out *string) error {
		return rows.Scan(out)
	}, `SELECT DISTINCT b.server_id `+authorizedToolJoin+` ORDER BY b.server_id`, p.TenantID, p.Kind, p.SubjectID)
}

func (s *SQLiteStore) checkVirtualServer(ctx context.Context, tenant, serverID string) error {
	var exists int
	return classifyLookup(s.db.QueryRowContext(ctx, `SELECT 1 FROM gateway_virtual_servers WHERE tenant = ? AND id = ?`,
		tenant, serverID).Scan(&exists))
}

const authorizedToolJoin = `
FROM gateway_grants g
JOIN gateway_capabilities c ON c.tenant = g.tenant AND c.permission = g.permission
JOIN gateway_tool_bindings b ON b.tenant = c.tenant AND b.capability_id = c.id
WHERE g.tenant = ? AND g.kind = ? AND g.subject = ?`

const authorizedToolRouteQuery = `
SELECT b.alias, b.capability_id, c.upstream_tool, u.endpoint
FROM gateway_grants g
JOIN gateway_capabilities c ON c.tenant = g.tenant AND c.permission = g.permission
JOIN gateway_tool_bindings b ON b.tenant = c.tenant AND b.capability_id = c.id
JOIN gateway_upstreams u ON u.tenant = c.tenant AND u.id = c.upstream_id
WHERE g.tenant = ? AND g.kind = ? AND g.subject = ? AND b.server_id = ?`

func (s *SQLiteStore) listTools(ctx context.Context, p identity.Principal, serverID string) ([]ToolRoute, error) {
	return queryMany(ctx, s.db, func(rows *sql.Rows, out *ToolRoute) error {
		return rows.Scan(&out.Alias, &out.CapabilityID, &out.UpstreamTool, &out.Endpoint)
	}, authorizedToolRouteQuery+` ORDER BY b.alias`, p.TenantID, p.Kind, p.SubjectID, serverID)
}

func (s *SQLiteStore) resolveTool(ctx context.Context, p identity.Principal, serverID, alias string) (ToolRoute, error) {
	var out ToolRoute
	err := s.db.QueryRowContext(ctx, authorizedToolRouteQuery+` AND b.alias = ?`, p.TenantID, p.Kind, p.SubjectID, serverID, alias).
		Scan(&out.Alias, &out.CapabilityID, &out.UpstreamTool, &out.Endpoint)
	return out, classifyLookup(err)
}

func (s *SQLiteStore) resolveA2A(ctx context.Context, p identity.Principal, id string) (string, error) {
	var endpoint string
	err := s.db.QueryRowContext(ctx, `SELECT u.endpoint
FROM gateway_capabilities c
JOIN gateway_grants g ON g.tenant = c.tenant AND g.permission = c.permission
JOIN gateway_upstreams u ON u.tenant = c.tenant AND u.id = c.upstream_id
WHERE c.tenant = ? AND c.id = ? AND c.protocol = 'a2a' AND g.kind = ? AND g.subject = ?`,
		p.TenantID, id, p.Kind, p.SubjectID).Scan(&endpoint)
	return endpoint, classifyLookup(err)
}

func requireChange(res sql.Result, err, absent error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n == 0 {
		return absent
	}
	return err
}

func classifyLookup(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func queryMany[T any](ctx context.Context, db *sql.DB, scan func(*sql.Rows, *T) error, query string, args ...any) ([]T, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []T
	for rows.Next() {
		var item T
		if err := scan(rows, &item); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
