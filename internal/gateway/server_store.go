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
	"github.com/miinhho/agent-board/internal/platform/schemainit"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
)

// ServerStore persists Gateway state in MySQL or PostgreSQL.
type ServerStore struct{ registryReader }

var _ DirectStore = (*ServerStore)(nil)

//go:embed migrations/mysql_001.sql
var mysqlSchema string

//go:embed migrations/postgres_001.sql
var postgresSchema string

func OpenServerStore(ctx context.Context, driver, dsn string) (*ServerStore, error) {
	db, err := serverdb.Open(ctx, driver, dsn)
	if err != nil {
		return nil, err
	}
	return openServerStore(ctx, db, driver, false)
}

// OpenInstalledServer opens a dedicated pristine or compatible Gateway database.
func OpenInstalledServer(ctx context.Context, connector serverdb.Connector) (*ServerStore, error) {
	db, err := connector.Open(ctx)
	if err != nil {
		return nil, err
	}
	return openServerStore(ctx, db, connector.Driver(), true)
}

func openServerStore(ctx context.Context, db *sql.DB, driver string, installed bool) (*ServerStore, error) {
	s := &ServerStore{registryReader{db: db, postgres: driver == "postgres"}}
	schema := mysqlSchema
	if s.postgres {
		schema = postgresSchema
	}
	init := func(conn schemainit.Conn) error {
		for statement := range strings.SplitSeq(schema, ";") {
			if q := strings.TrimSpace(statement); q != "" {
				if _, err := conn.ExecContext(ctx, q); err != nil {
					return err
				}
			}
		}
		if !s.postgres {
			return ensureGrantPageIndex(ctx, conn, driver)
		}
		return nil
	}
	var err error
	if installed {
		err = schemainit.InitInstalledServer(ctx, db, driver, "gateway", "gateway", gatewayPostgresSchemaLock, nil, init)
	} else {
		err = schemainit.InitServer(ctx, db, driver, "gateway", gatewayPostgresSchemaLock, init)
	}
	if err == nil && s.postgres {
		err = ensurePostgresGatewayUpgrade(ctx, db)
	}
	if err != nil {
		return nil, errors.Join(fmt.Errorf("initialize gateway schema: %w", err), db.Close())
	}
	return s, nil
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

func (t serverTx) putUpstream(ctx context.Context, namespace string, u Upstream) error {
	if err := t.exec(ctx, `INSERT INTO gateway_upstreams(namespace,id,protocol,endpoint) VALUES(?,?,?,?)`+t.store.ignoreDuplicate("id"), namespace, u.ID, u.Protocol, u.Endpoint); err != nil {
		return err
	}
	var protocol Protocol
	if err := t.one(ctx, `SELECT protocol FROM gateway_upstreams WHERE namespace=? AND id=? FOR UPDATE`, namespace, u.ID).Scan(&protocol); err != nil {
		return err
	}
	if protocol != u.Protocol {
		return ErrConflict
	}
	if err := t.exec(ctx, `UPDATE gateway_upstreams SET endpoint=? WHERE namespace=? AND id=?`, u.Endpoint, namespace, u.ID); err != nil {
		return err
	}
	if protocol == A2A {
		return t.exec(ctx, `DELETE FROM gateway_a2a_cards WHERE namespace=? AND upstream_id=?`, namespace, u.ID)
	}
	return nil
}
func (s *ServerStore) PutUpstream(ctx context.Context, namespace string, u Upstream) error {
	return s.transact(ctx, func(t serverTx) error { return t.putUpstream(ctx, namespace, u) })
}
func (s *ServerStore) RegisterA2AInterface(ctx context.Context, namespace, id, endpoint string, streaming, push bool) error {
	flag := func(b bool) int {
		if b {
			return 1
		}
		return 0
	}
	return s.transact(ctx, func(t serverTx) error {
		if err := t.putUpstream(ctx, namespace, Upstream{id, A2A, endpoint}); err != nil {
			return err
		}
		return t.exec(ctx, `INSERT INTO gateway_a2a_cards(namespace,upstream_id,streaming,push) VALUES(?,?,?,?)`, namespace, id, flag(streaming), flag(push))
	})
}

func (s *ServerStore) PutCapability(ctx context.Context, namespace string, c Capability) error {
	family := "tool"
	if c.Protocol == A2A && c.Command == nil {
		family = "a2a"
	}
	return s.transact(ctx, func(t serverTx) error {
		// A2A and tool revisions share an ID namespace. Lock even a new ID,
		// so two pools cannot register incompatible families concurrently.
		if err := t.exec(ctx, `INSERT INTO gateway_capability_names(namespace,id,family) VALUES(?,?,?)`+s.ignoreDuplicate("id"), namespace, c.ID, family); err != nil {
			return err
		}
		var registered string
		if err := t.one(ctx, `SELECT family FROM gateway_capability_names WHERE namespace=? AND id=? FOR UPDATE`, namespace, c.ID).Scan(&registered); err != nil {
			return err
		}
		if family != registered {
			return ErrConflict
		}
		if family == "a2a" {
			return t.putAgent(ctx, namespace, c)
		}
		return t.putTool(ctx, namespace, c)
	})
}

func (t serverTx) putAgent(ctx context.Context, namespace string, c Capability) error {
	var matches bool
	err := t.one(ctx, `SELECT upstream_id=? AND protocol=? AND upstream_tool=? FROM gateway_capabilities WHERE namespace=? AND id=?`, c.UpstreamID, c.Protocol, c.UpstreamTool, namespace, c.ID).Scan(&matches)
	if errors.Is(err, sql.ErrNoRows) {
		return foreignKeyError(t.exec(ctx, `INSERT INTO gateway_capabilities(namespace,id,protocol,upstream_id,upstream_tool,permission,description) VALUES(?,?,?,?,?,?,?)`, namespace, c.ID, c.Protocol, c.UpstreamID, c.UpstreamTool, c.Permission, []byte(c.Description)))
	}
	if err != nil {
		return err
	}
	if !matches {
		return ErrConflict
	}
	return t.exec(ctx, `UPDATE gateway_capabilities SET permission=?,description=? WHERE namespace=? AND id=?`, c.Permission, []byte(c.Description), namespace, c.ID)
}

func (t serverTx) putTool(ctx context.Context, namespace string, c Capability) error {
	var target CommandTarget
	var peer, protocol any
	if c.Command != nil {
		target = *c.Command
	} else {
		peer, protocol = c.UpstreamID, c.Protocol
	}
	var sameRoute, sameMetadata bool
	err := t.one(ctx, `SELECT COALESCE(upstream_id,'')=? AND COALESCE(protocol,'')=? AND upstream_tool=? AND command_id=? AND command_revision=? AND input_schema=? AND output_schema=?, permission=? AND description=? FROM gateway_tool_revisions WHERE namespace=? AND id=? AND public_revision=?`, c.UpstreamID, c.Protocol, c.UpstreamTool, target.ID, target.Revision, c.InputSchema, c.OutputSchema, c.Permission, []byte(c.Description), namespace, c.ID, c.Revision).Scan(&sameRoute, &sameMetadata)
	if errors.Is(err, sql.ErrNoRows) {
		return foreignKeyError(t.exec(ctx, `INSERT INTO gateway_tool_revisions(namespace,id,public_revision,upstream_id,protocol,upstream_tool,command_id,command_revision,permission,description,input_schema,output_schema) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, namespace, c.ID, c.Revision, peer, protocol, c.UpstreamTool, target.ID, target.Revision, c.Permission, []byte(c.Description), c.InputSchema, c.OutputSchema))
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
	return t.exec(ctx, `UPDATE gateway_tool_revisions SET permission=?,description=? WHERE namespace=? AND id=? AND public_revision=''`, c.Permission, []byte(c.Description), namespace, c.ID)
}

func (s *ServerStore) SetGrant(ctx context.Context, namespace string, g Grant, allowed bool) error {
	q := `DELETE FROM gateway_grants WHERE namespace=? AND kind=? AND subject=? AND permission=?`
	if allowed {
		q = `INSERT INTO gateway_grants(namespace,kind,subject,permission) VALUES(?,?,?,?)` + s.ignoreDuplicate("permission")
	}
	_, err := s.db.ExecContext(ctx, s.bind(q), namespace, g.Kind, g.SubjectID, g.Permission)
	return err
}
func (s *ServerStore) PutVirtualServer(ctx context.Context, namespace string, v VirtualServer) error {
	return s.WriteVirtualServer(ctx, namespace, v, nil)
}

func (s *ServerStore) WriteVirtualServer(ctx context.Context, namespace string, v VirtualServer, expectedTag *string) error {
	return s.writeVirtualServer(ctx, namespace, v, expectedTag, true)
}

func (s *ServerStore) writeDirectPublication(ctx context.Context, namespace string, v VirtualServer, expectedTag *string) error {
	return s.writeVirtualServer(ctx, namespace, v, expectedTag, false)
}

func (s *ServerStore) writeVirtualServer(ctx context.Context, namespace string, v VirtualServer, expectedTag *string, allowCommands bool) error {
	return s.transact(ctx, func(t serverTx) error {
		const insert = `INSERT INTO gateway_virtual_servers(namespace,id) VALUES(?,?)`
		switch {
		case expectedTag == nil:
			if err := t.exec(ctx, insert+s.ignoreDuplicate("id"), namespace, v.ID); err != nil {
				return err
			}
		case *expectedTag == "":
			if err := t.exec(ctx, insert, namespace, v.ID); err != nil {
				var my *mysql.MySQLError
				var pg *pgconn.PgError
				if errors.As(err, &my) && my.Number == 1062 || errors.As(err, &pg) && pg.Code == "23505" {
					return ErrConflict
				}
				return err
			}
		}
		if expectedTag == nil || *expectedTag != "" {
			var n int
			if err := t.one(ctx, `SELECT 1 FROM gateway_virtual_servers WHERE namespace=? AND id=? FOR UPDATE`, namespace, v.ID).Scan(&n); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return ErrStalePublication
				}
				return err
			}
		}
		if expectedTag != nil && *expectedTag != "" {
			query := func(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
				return t.tx.QueryContext(ctx, s.bind(q), args...)
			}
			if err := matchPublication(ctx, query, namespace, v.ID, *expectedTag); err != nil {
				return err
			}
		}
		if err := t.exec(ctx, `DELETE FROM gateway_publications WHERE namespace=? AND server_id=?`, namespace, v.ID); err != nil {
			return err
		}
		for _, b := range v.Tools {
			if !allowCommands {
				res, err := t.tx.ExecContext(ctx, s.bind(`INSERT INTO gateway_publications(namespace,server_id,alias,capability_id,public_revision)
SELECT namespace, ?, ?, id, public_revision FROM gateway_tool_revisions
WHERE namespace=? AND id=? AND public_revision=? AND command_id=''`), v.ID, b.Alias, namespace, b.CapabilityID, b.Revision)
				if err := requireChange(res, err, ErrNotFound); err != nil {
					return fmt.Errorf("bind virtual tool %q: %w", b.Alias, err)
				}
				continue
			}
			if err := t.exec(ctx, `INSERT INTO gateway_publications(namespace,server_id,alias,capability_id,public_revision) VALUES(?,?,?,?,?)`, namespace, v.ID, b.Alias, b.CapabilityID, b.Revision); err != nil {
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
func (s *ServerStore) BindA2ATask(ctx context.Context, p identity.Actor, capabilityID, key string, r A2ATaskRoute) (string, error) {
	var handle string
	err := s.transact(ctx, func(t serverTx) error {
		var endpoint string
		if err := t.one(ctx, `SELECT u.endpoint `+authorizedA2ARoute+` FOR SHARE`, p.Namespace, capabilityID, p.Kind, p.SubjectID).Scan(&endpoint); err != nil {
			return classifyLookup(err)
		}
		if endpoint != r.Endpoint {
			return ErrUpstream
		}
		hash := pairHash(key, r.UpstreamID)
		if err := t.exec(ctx, `INSERT INTO gateway_a2a_tasks(id,upstream_task_hash,namespace,kind,subject,capability_id,endpoint,endpoint_key,upstream_id,context_id) VALUES(?,?,?,?,?,?,?,?,?,?)`+s.ignoreDuplicate("id"), []byte(rand.Text()), hash, p.Namespace, p.Kind, p.SubjectID, capabilityID, r.Endpoint, key, []byte(r.UpstreamID), []byte(r.ContextID)); err != nil {
			return err
		}
		err := t.one(ctx, `SELECT id FROM gateway_a2a_tasks WHERE upstream_task_hash=? AND namespace=? AND kind=? AND subject=? AND capability_id=? AND endpoint=? AND endpoint_key=? AND upstream_id=? AND context_id=?`, hash, p.Namespace, p.Kind, p.SubjectID, capabilityID, r.Endpoint, key, []byte(r.UpstreamID), []byte(r.ContextID)).Scan(&handle)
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
