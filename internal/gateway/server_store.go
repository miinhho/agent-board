package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

// ServerStore persists Gateway state in MySQL or PostgreSQL.
type ServerStore struct{ registryReader }

var _ Store = (*ServerStore)(nil)

//go:embed migrations/mysql_001.sql
var mysqlSchema string

//go:embed migrations/postgres_001.sql
var postgresSchema string

func OpenServerStore(ctx context.Context, driver, dsn string) (*ServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	s := &ServerStore{registryReader{db: db, postgres: driver == "postgres"}}
	if err := s.migrate(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("initialize gateway schema: %w", err), db.Close())
	}
	return s, nil
}

type schemaConn interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *ServerStore) migrate(ctx context.Context) error {
	var conn schemaConn = s.db
	schema := mysqlSchema
	var tx *sql.Tx
	if s.postgres {
		var err error
		tx, err = s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		// Concurrent first-time CREATE TABLE IF NOT EXISTS can race on pg_type.
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(1150154945, 1)`); err != nil {
			return err
		}
		schema, conn = postgresSchema, tx
	}
	if _, err := conn.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS gateway_schema (version INTEGER PRIMARY KEY)`); err != nil {
		return err
	}
	var version int
	if err := conn.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM gateway_schema`).Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		// MySQL DDL commits implicitly. Each step is restartable, including
		// concurrent initializers racing to record the completed version.
		for statement := range strings.SplitSeq(schema, ";") {
			if q := strings.TrimSpace(statement); q != "" {
				if _, err := conn.ExecContext(ctx, q); err != nil {
					return err
				}
			}
		}
		if _, err := conn.ExecContext(ctx, `INSERT INTO gateway_schema(version) VALUES(1)`+s.ignoreDuplicate("version")); err != nil {
			return err
		}
	case 1:
	default:
		return fmt.Errorf("unsupported gateway schema version %d", version)
	}
	if tx != nil {
		return tx.Commit()
	}
	return nil
}

// A duplicate is expected on replay; unlike INSERT IGNORE, do not suppress
// foreign-key violations, oversize values, or other registration failures.
func (s *ServerStore) ignoreDuplicate(column string) string {
	if s.postgres {
		return " ON CONFLICT DO NOTHING"
	}
	return " ON DUPLICATE KEY UPDATE " + column + "=" + column
}

type serverTx struct {
	tx    *sql.Tx
	store *ServerStore
}

func (s *ServerStore) transact(ctx context.Context, fn func(serverTx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(serverTx{tx, s}); err != nil {
		return err
	}
	return tx.Commit()
}

func (t serverTx) exec(ctx context.Context, q string, args ...any) error {
	_, err := t.tx.ExecContext(ctx, t.store.bind(q), args...)
	return err
}
func (t serverTx) one(ctx context.Context, q string, args ...any) *sql.Row {
	return t.tx.QueryRowContext(ctx, t.store.bind(q), args...)
}

func foreignKeyError(err error) error {
	var my *mysql.MySQLError
	var pg *pgconn.PgError
	if errors.As(err, &my) && my.Number == 1452 || errors.As(err, &pg) && pg.Code == "23503" {
		return ErrNotFound
	}
	return err
}

func (t serverTx) putUpstream(ctx context.Context, tenant string, u Upstream) error {
	if err := t.exec(ctx, `INSERT INTO gateway_upstreams(tenant,id,protocol,endpoint) VALUES(?,?,?,?)`+t.store.ignoreDuplicate("id"), tenant, u.ID, u.Protocol, u.Endpoint); err != nil {
		return err
	}
	var protocol Protocol
	if err := t.one(ctx, `SELECT protocol FROM gateway_upstreams WHERE tenant=? AND id=? FOR UPDATE`, tenant, u.ID).Scan(&protocol); err != nil {
		return err
	}
	if protocol != u.Protocol {
		return ErrConflict
	}
	if err := t.exec(ctx, `UPDATE gateway_upstreams SET endpoint=? WHERE tenant=? AND id=?`, u.Endpoint, tenant, u.ID); err != nil {
		return err
	}
	if protocol == A2A {
		return t.exec(ctx, `DELETE FROM gateway_a2a_cards WHERE tenant=? AND upstream_id=?`, tenant, u.ID)
	}
	return nil
}
func (s *ServerStore) PutUpstream(ctx context.Context, tenant string, u Upstream) error {
	return s.transact(ctx, func(t serverTx) error { return t.putUpstream(ctx, tenant, u) })
}
func (s *ServerStore) RegisterA2AInterface(ctx context.Context, tenant, id, endpoint string, streaming, push bool) error {
	flag := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	return s.transact(ctx, func(t serverTx) error {
		if err := t.putUpstream(ctx, tenant, Upstream{id, A2A, endpoint}); err != nil {
			return err
		}
		return t.exec(ctx, `INSERT INTO gateway_a2a_cards(tenant,upstream_id,streaming,push) VALUES(?,?,?,?)`, tenant, id, flag(streaming), flag(push))
	})
}

func (s *ServerStore) PutCapability(ctx context.Context, tenant string, c Capability) error {
	family := "tool"
	if c.Protocol == A2A && c.Command == nil {
		family = "a2a"
	}
	return s.transact(ctx, func(t serverTx) error {
		// A2A and tool revisions share an ID namespace. Lock even a new ID,
		// so two pools cannot register incompatible families concurrently.
		if err := t.exec(ctx, `INSERT INTO gateway_capability_names(tenant,id,family) VALUES(?,?,?)`+s.ignoreDuplicate("id"), tenant, c.ID, family); err != nil {
			return err
		}
		var registered string
		if err := t.one(ctx, `SELECT family FROM gateway_capability_names WHERE tenant=? AND id=? FOR UPDATE`, tenant, c.ID).Scan(&registered); err != nil {
			return err
		}
		if family != registered {
			return ErrConflict
		}
		if family == "a2a" {
			return t.putAgent(ctx, tenant, c)
		}
		return t.putTool(ctx, tenant, c)
	})
}

func (t serverTx) putAgent(ctx context.Context, tenant string, c Capability) error {
	var matches bool
	err := t.one(ctx, `SELECT upstream_id=? AND protocol=? AND upstream_tool=? FROM gateway_capabilities WHERE tenant=? AND id=?`, c.UpstreamID, c.Protocol, c.UpstreamTool, tenant, c.ID).Scan(&matches)
	if errors.Is(err, sql.ErrNoRows) {
		return foreignKeyError(t.exec(ctx, `INSERT INTO gateway_capabilities(tenant,id,protocol,upstream_id,upstream_tool,permission,description) VALUES(?,?,?,?,?,?,?)`, tenant, c.ID, c.Protocol, c.UpstreamID, c.UpstreamTool, c.Permission, []byte(c.Description)))
	}
	if err != nil {
		return err
	}
	if !matches {
		return ErrConflict
	}
	return t.exec(ctx, `UPDATE gateway_capabilities SET permission=?,description=? WHERE tenant=? AND id=?`, c.Permission, []byte(c.Description), tenant, c.ID)
}

func (t serverTx) putTool(ctx context.Context, tenant string, c Capability) error {
	var target CommandTarget
	var peer, protocol any
	if c.Command != nil {
		target = *c.Command
	} else {
		peer, protocol = c.UpstreamID, c.Protocol
	}
	var sameRoute, sameMetadata bool
	err := t.one(ctx, `SELECT COALESCE(upstream_id,'')=? AND COALESCE(protocol,'')=? AND upstream_tool=? AND command_id=? AND command_revision=? AND input_schema=? AND output_schema=?, permission=? AND description=? FROM gateway_tool_revisions WHERE tenant=? AND id=? AND public_revision=?`, c.UpstreamID, c.Protocol, c.UpstreamTool, target.ID, target.Revision, c.InputSchema, c.OutputSchema, c.Permission, []byte(c.Description), tenant, c.ID, c.Revision).Scan(&sameRoute, &sameMetadata)
	if errors.Is(err, sql.ErrNoRows) {
		return foreignKeyError(t.exec(ctx, `INSERT INTO gateway_tool_revisions(tenant,id,public_revision,upstream_id,protocol,upstream_tool,command_id,command_revision,permission,description,input_schema,output_schema) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, tenant, c.ID, c.Revision, peer, protocol, c.UpstreamTool, target.ID, target.Revision, c.Permission, []byte(c.Description), c.InputSchema, c.OutputSchema))
	}
	if err != nil {
		return err
	}
	if !sameRoute || c.Revision != "" && !sameMetadata {
		return ErrConflict
	}
	if sameMetadata {
		return nil
	}
	return t.exec(ctx, `UPDATE gateway_tool_revisions SET permission=?,description=? WHERE tenant=? AND id=? AND public_revision=''`, c.Permission, []byte(c.Description), tenant, c.ID)
}

func (s *ServerStore) SetGrant(ctx context.Context, tenant string, g Grant, allowed bool) error {
	q := `DELETE FROM gateway_grants WHERE tenant=? AND kind=? AND subject=? AND permission=?`
	if allowed {
		q = `INSERT INTO gateway_grants(tenant,kind,subject,permission) VALUES(?,?,?,?)` + s.ignoreDuplicate("permission")
	}
	_, err := s.db.ExecContext(ctx, s.bind(q), tenant, g.Kind, g.SubjectID, g.Permission)
	return err
}
func (s *ServerStore) PutVirtualServer(ctx context.Context, tenant string, v VirtualServer) error {
	return s.transact(ctx, func(t serverTx) error {
		if err := t.exec(ctx, `INSERT INTO gateway_virtual_servers(tenant,id) VALUES(?,?)`+s.ignoreDuplicate("id"), tenant, v.ID); err != nil {
			return err
		}
		var n int
		if err := t.one(ctx, `SELECT 1 FROM gateway_virtual_servers WHERE tenant=? AND id=? FOR UPDATE`, tenant, v.ID).Scan(&n); err != nil {
			return err
		}
		if err := t.exec(ctx, `DELETE FROM gateway_publications WHERE tenant=? AND server_id=?`, tenant, v.ID); err != nil {
			return err
		}
		for _, b := range v.Tools {
			if err := t.exec(ctx, `INSERT INTO gateway_publications(tenant,server_id,alias,capability_id,public_revision) VALUES(?,?,?,?,?)`, tenant, v.ID, b.Alias, b.CapabilityID, b.Revision); err != nil {
				return foreignKeyError(err)
			}
		}
		return nil
	})
}

// Neither URLs nor provider task IDs fit a portable unique index. Frame the
// pair before hashing, and check the original bytes before returning a replay.
func pairHash(a, b string) []byte {
	h := sha256.New()
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(a)))
	h.Write(n[:])
	h.Write([]byte(a))
	h.Write([]byte(b))
	return h.Sum(nil)
}
func (s *ServerStore) BindA2ATask(ctx context.Context, p identity.Principal, capabilityID, key string, r A2ATaskRoute) (string, error) {
	var handle string
	err := s.transact(ctx, func(t serverTx) error {
		var endpoint string
		if err := t.one(ctx, `SELECT u.endpoint `+authorizedA2ARoute+` FOR SHARE`, p.TenantID, capabilityID, p.Kind, p.SubjectID).Scan(&endpoint); err != nil {
			return classifyLookup(err)
		}
		if endpoint != r.Endpoint {
			return ErrUpstream
		}
		hash := pairHash(key, r.UpstreamID)
		if err := t.exec(ctx, `INSERT INTO gateway_a2a_tasks(id,namespace_hash,tenant,kind,subject,capability_id,endpoint,endpoint_key,upstream_id,context_id) VALUES(?,?,?,?,?,?,?,?,?,?)`+s.ignoreDuplicate("id"), []byte(rand.Text()), hash, p.TenantID, p.Kind, p.SubjectID, capabilityID, r.Endpoint, key, []byte(r.UpstreamID), []byte(r.ContextID)); err != nil {
			return err
		}
		err := t.one(ctx, `SELECT id FROM gateway_a2a_tasks WHERE namespace_hash=? AND tenant=? AND kind=? AND subject=? AND capability_id=? AND endpoint=? AND endpoint_key=? AND upstream_id=? AND context_id=?`, hash, p.TenantID, p.Kind, p.SubjectID, capabilityID, r.Endpoint, key, []byte(r.UpstreamID), []byte(r.ContextID)).Scan(&handle)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrUpstream
		}
		return err
	})
	if err != nil {
		return "", err
	}
	return handle, nil
}
