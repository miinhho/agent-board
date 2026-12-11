package gateway

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"strconv"
	"strings"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// The three databases share the same grant and route reads. In particular,
// callbacks and task lookups never rely on a grant cached by the transport.
type registryReader struct {
	db       *sql.DB
	postgres bool
}

// bind numbers the parameter markers in our static SQL for PostgreSQL. No
// queries passed here contain quoted or user-supplied question marks.
func (s *registryReader) bind(query string) string {
	if !s.postgres {
		return query
	}
	var b strings.Builder
	for n := 1; ; n++ {
		before, rest, ok := strings.Cut(query, "?")
		b.WriteString(before)
		if !ok {
			return b.String()
		}
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(n))
		query = rest
	}
}

func (s *registryReader) query(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return s.db.QueryContext(ctx, s.bind(q), args...)
}
func (s *registryReader) row(ctx context.Context, q string, args ...any) *sql.Row {
	return s.db.QueryRowContext(ctx, s.bind(q), args...)
}

func (s *registryReader) Close() error { return s.db.Close() }

func (s *registryReader) ListUpstreams(ctx context.Context, namespace string) ([]Upstream, error) {
	return queryMany(ctx, s.query, func(rows *sql.Rows, out *Upstream) error {
		return rows.Scan(&out.ID, &out.Protocol, &out.Endpoint)
	}, `SELECT id, protocol, endpoint FROM gateway_upstreams WHERE namespace = ? ORDER BY id`, namespace)
}

func (s *registryReader) ListCapabilities(ctx context.Context, p identity.Actor) ([]Capability, error) {
	return queryMany(ctx, s.query, func(rows *sql.Rows, out *Capability) error {
		var target CommandTarget
		err := rows.Scan(&out.ID, &out.UpstreamID, &out.Protocol, &out.UpstreamTool, &out.Permission, &out.Description, &target.ID, &target.Revision, &out.Revision, &out.InputSchema, &out.OutputSchema)
		if err == nil && target.ID != "" {
			out.Command = &target
		}
		return err
	}, `SELECT c.id, COALESCE(c.upstream_id,''), COALESCE(c.protocol,''), c.upstream_tool, c.permission, c.description, c.command_id, c.command_revision, c.public_revision, c.input_schema, c.output_schema
FROM gateway_grants g JOIN (
  SELECT namespace,id,upstream_id,protocol,upstream_tool,permission,description,command_id,command_revision,public_revision,input_schema,output_schema FROM gateway_tool_revisions
  UNION ALL SELECT namespace,id,upstream_id,protocol,upstream_tool,permission,description,'','','','','' FROM gateway_capabilities
) c ON c.namespace=g.namespace AND c.permission=g.permission
WHERE g.namespace=? AND g.kind=? AND g.subject=? ORDER BY c.id,c.public_revision`, p.Namespace, p.Kind, p.SubjectID)
}

func (s *registryReader) ListVirtualServers(ctx context.Context, p identity.Actor) ([]string, error) {
	return queryMany(ctx, s.query, func(rows *sql.Rows, out *string) error {
		return rows.Scan(out)
	}, `SELECT DISTINCT b.server_id `+authorizedToolJoin+` ORDER BY b.server_id`, p.Namespace, p.Kind, p.SubjectID)
}

func (s *registryReader) DiscoverVirtualServers(ctx context.Context, p identity.Actor, eligible func(CommandBinding) bool) ([]string, error) {
	rows, err := s.query(ctx, `
SELECT DISTINCT b.server_id, c.id, c.public_revision, c.command_id, c.command_revision `+authorizedToolJoin+`
ORDER BY b.server_id`, p.Namespace, p.Kind, p.SubjectID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		var binding CommandBinding
		if err := rows.Scan(&id, &binding.CapabilityID, &binding.CapabilityRevision, &binding.Target.ID, &binding.Target.Revision); err != nil {
			return nil, err
		}
		if len(ids) > 0 && ids[len(ids)-1] == id {
			continue
		}
		if binding.Target.ID == "" || eligible(binding) {
			ids = append(ids, id)
		}
	}
	return ids, rows.Err()
}

func (s *registryReader) CheckVirtualServer(ctx context.Context, namespace, serverID string) error {
	var exists int
	return classifyLookup(s.row(ctx, `SELECT 1 FROM gateway_virtual_servers WHERE namespace = ? AND id = ?`,
		namespace, serverID).Scan(&exists))
}

const authorizedRevisions = `
FROM gateway_grants g
JOIN gateway_tool_revisions c ON c.namespace=g.namespace AND c.permission=g.permission`

const publishedRevisions = authorizedRevisions + `
JOIN gateway_publications b ON b.namespace=c.namespace AND b.capability_id=c.id AND b.public_revision=c.public_revision`

const authorizedToolFilter = `
WHERE g.namespace = ? AND g.kind = ? AND g.subject = ?`

const authorizedToolJoin = publishedRevisions + authorizedToolFilter

const routeFields = `c.id,c.public_revision,c.input_schema,c.output_schema,c.description,c.upstream_tool,COALESCE(u.endpoint,''),c.command_id,c.command_revision `
const routeEndpoint = ` LEFT JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id `
const authorizedToolRouteQuery = `SELECT b.alias,` + routeFields + publishedRevisions + routeEndpoint + authorizedToolFilter + ` AND b.server_id=?`

type scanner interface {
	Scan(...any) error
}

func scanToolRoute(row scanner, out *ToolRoute) error {
	var target CommandTarget
	if err := row.Scan(&out.Alias, &out.CapabilityID, &out.Revision, &out.InputSchema, &out.OutputSchema, &out.Description, &out.UpstreamTool, &out.Endpoint, &target.ID, &target.Revision); err != nil {
		return err
	}
	if target.ID != "" {
		out.Command = &target
	}
	return nil
}

func (s *registryReader) ListTools(ctx context.Context, p identity.Actor, serverID string) ([]ToolRoute, error) {
	return queryMany(ctx, s.query, func(rows *sql.Rows, out *ToolRoute) error {
		return scanToolRoute(rows, out)
	}, authorizedToolRouteQuery+` ORDER BY b.alias`, p.Namespace, p.Kind, p.SubjectID, serverID)
}

func (s *registryReader) ResolveTool(ctx context.Context, p identity.Actor, serverID, alias string) (ToolRoute, error) {
	var out ToolRoute
	row := s.row(ctx, authorizedToolRouteQuery+` AND b.alias = ?`, p.Namespace, p.Kind, p.SubjectID, serverID, alias)
	err := scanToolRoute(row, &out)
	return out, classifyLookup(err)
}

func (s *registryReader) ResolveRevision(ctx context.Context, p identity.Actor, id, revision string) (ToolRoute, error) {
	var out ToolRoute
	row := s.row(ctx, `SELECT '',`+routeFields+authorizedRevisions+routeEndpoint+authorizedToolFilter+` AND c.id=? AND c.public_revision=?`,
		p.Namespace, p.Kind, p.SubjectID, id, revision)
	err := scanToolRoute(row, &out)
	return out, classifyLookup(err)
}

func (s *registryReader) GetManagedCommandTarget(ctx context.Context, namespace, id, revision string) (CommandTarget, error) {
	var target CommandTarget
	err := s.row(ctx, `SELECT command_id,command_revision FROM gateway_tool_revisions
		WHERE namespace=? AND id=? AND public_revision=? AND command_id<>''`, namespace, id, revision).
		Scan(&target.ID, &target.Revision)
	return target, classifyLookup(err)
}

const authorizedA2ARoute = `
FROM gateway_capabilities c
JOIN gateway_grants g ON g.namespace = c.namespace AND g.permission = c.permission
JOIN gateway_upstreams u ON u.namespace = c.namespace AND u.id = c.upstream_id
WHERE c.namespace = ? AND c.id = ? AND c.protocol = 'a2a' AND g.kind = ? AND g.subject = ?`

func (s *registryReader) ResolveA2A(ctx context.Context, p identity.Actor, id string) (A2ATarget, error) {
	var target A2ATarget
	err := s.row(ctx, `SELECT u.id,u.endpoint `+authorizedA2ARoute, p.Namespace, id, p.Kind, p.SubjectID).Scan(&target.UpstreamID, &target.Endpoint)
	return target, classifyLookup(err)
}

func (s *registryReader) InspectA2A(ctx context.Context, namespace, id string) (A2ATarget, error) {
	var target A2ATarget
	err := s.row(ctx, `
SELECT u.id,u.endpoint FROM gateway_capabilities c
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id AND u.protocol='a2a'
WHERE c.namespace=? AND c.id=? AND c.protocol='a2a'`, namespace, id).Scan(&target.UpstreamID, &target.Endpoint)
	return target, classifyLookup(err)
}

func (s *registryReader) ResolveA2ATask(ctx context.Context, p identity.Actor, capabilityID, id string) (A2ATaskRoute, error) {
	var route A2ATaskRoute
	// Task lookup accepts any nonempty JSON string, including NUL. PostgreSQL
	// therefore stores the handle as BYTEA; SQLite's existing key is TEXT.
	var handle any = id
	if s.postgres {
		handle = []byte(id)
	}
	err := s.row(ctx, `
SELECT t.endpoint, t.upstream_id, t.context_id, u.id
FROM gateway_a2a_tasks t
JOIN gateway_capabilities c ON c.namespace = t.namespace AND c.id = t.capability_id AND c.protocol = 'a2a'
JOIN gateway_upstreams u ON u.namespace = c.namespace AND u.id = c.upstream_id AND u.endpoint = t.endpoint
JOIN gateway_grants g ON g.namespace = t.namespace AND g.kind = t.kind AND g.subject = t.subject AND g.permission = c.permission
WHERE t.id = ? AND t.namespace = ? AND t.kind = ? AND t.subject = ? AND t.capability_id = ?`,
		handle, p.Namespace, p.Kind, p.SubjectID, capabilityID).Scan(&route.Endpoint, &route.UpstreamID, &route.ContextID, &route.RegistryUpstreamID)
	return route, classifyLookup(err)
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

func queryMany[T any](ctx context.Context, execute func(context.Context, string, ...any) (*sql.Rows, error), scan func(*sql.Rows, *T) error, query string, args ...any) ([]T, error) {
	rows, err := execute(ctx, query, args...)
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

func (s *registryReader) A2AFeatures(ctx context.Context, p identity.Actor, capability, endpoint string) (streaming, push bool, err error) {
	err = s.row(ctx, `SELECT
		COALESCE((SELECT streaming FROM gateway_a2a_cards WHERE namespace=c.namespace AND upstream_id=u.id),1),
		COALESCE((SELECT push FROM gateway_a2a_cards WHERE namespace=c.namespace AND upstream_id=u.id),1)
		`+authorizedA2ARoute+` AND u.endpoint=?`, p.Namespace, capability, p.Kind, p.SubjectID, endpoint).Scan(&streaming, &push)
	return streaming, push, classifyLookup(err)
}

func (s *registryReader) ResolvePushDelivery(ctx context.Context, hash [sha256.Size]byte) (PushDelivery, error) {
	var d PushDelivery
	err := s.row(ctx, `SELECT t.namespace,t.kind,t.subject,t.capability_id,t.id,b.id,b.remote_id,b.destination,b.notification_token,t.endpoint,t.upstream_id,t.context_id,u.id,COALESCE(b.access_authority,''),COALESCE(b.access_credential,''),COALESCE(b.relay_url,'')
	FROM gateway_a2a_push b JOIN gateway_a2a_tasks t ON t.id=b.task_id
	JOIN gateway_capabilities c ON c.namespace=t.namespace AND c.id=t.capability_id AND c.protocol='a2a'
	JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id AND u.endpoint=t.endpoint
	JOIN gateway_grants g ON g.namespace=t.namespace AND g.kind=t.kind AND g.subject=t.subject AND g.permission=c.permission
	WHERE b.credential_hash=?`, hash[:]).Scan(&d.Owner.Namespace, &d.Owner.Kind, &d.Owner.SubjectID, &d.Capability, &d.Task, &d.ID, &d.RemoteID, &d.Destination, &d.Token, &d.Endpoint, &d.UpstreamID, &d.ContextID, &d.RegistryUpstreamID, &d.Access.AuthorityID, &d.Access.CredentialID, &d.RelayURL)
	return d, classifyLookup(err)
}
