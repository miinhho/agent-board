package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// PushTask is a request-scoped handle for a caller authorized on the original route.
type PushTask struct {
	A2ATaskRoute
	PushBindings
}

type PushBindings interface {
	Reserve(context.Context, PushBinding) (PushBinding, string, error)
	Binding(context.Context, string) (PushBinding, error)
	Bindings(context.Context, string, int) ([]PushBinding, error)
	Remove(context.Context, PushBinding) error
}

// A2ATransportStore persists atomic discovery registrations and per-task push
// configuration. A delivery lookup must also verify the owner's current route.
type A2ATransportStore interface {
	RegisterA2AInterface(context.Context, string, string, string, bool, bool) error
	A2AFeatures(context.Context, identity.Principal, string, string) (bool, bool, error)
	PushBindingsForTask(string) PushBindings
	ResolvePushDelivery(context.Context, [sha256.Size]byte) (PushDelivery, error)
}

type sqlitePushBindings struct {
	id string
	db *sql.DB
}

func (s *SQLiteStore) PushBindingsForTask(id string) PushBindings {
	return sqlitePushBindings{id, s.db}
}

type PushBinding struct{ ID, RemoteID, Destination, Token string }

func (s *Service) ResolvePushTask(ctx context.Context, p identity.Principal, capability, id string) (PushTask, error) {
	r, err := s.ResolveA2ATask(ctx, p, capability, id)
	if err != nil {
		return PushTask{}, err
	}
	return PushTask{r, s.store.PushBindingsForTask(id)}, nil
}

func (t sqlitePushBindings) Reserve(ctx context.Context, b PushBinding) (PushBinding, string, error) {
	if b.ID == "" {
		b.ID = rand.Text()
	}
	b.RemoteID = rand.Text()
	bearer := rand.Text()
	digest := sha256.Sum256([]byte(bearer))
	res, err := t.db.ExecContext(ctx, `INSERT INTO gateway_a2a_push(task_id,id,remote_id,credential_hash,destination,notification_token) VALUES(?,?,?,?,?,?) ON CONFLICT(task_id,id) DO NOTHING`, t.id, b.ID, b.RemoteID, digest[:], b.Destination, b.Token)
	return b, bearer, requireChange(res, err, ErrInvalid)
}
func (t sqlitePushBindings) Binding(ctx context.Context, id string) (PushBinding, error) {
	var b PushBinding
	err := t.db.QueryRowContext(ctx, `SELECT id,remote_id,destination,notification_token FROM gateway_a2a_push WHERE task_id=? AND id=?`, t.id, id).Scan(&b.ID, &b.RemoteID, &b.Destination, &b.Token)
	return b, classifyLookup(err)
}
func (t sqlitePushBindings) Bindings(ctx context.Context, after string, n int) ([]PushBinding, error) {
	return queryMany(ctx, t.db, func(rows *sql.Rows, b *PushBinding) error {
		return rows.Scan(&b.ID, &b.RemoteID, &b.Destination, &b.Token)
	}, `SELECT id,remote_id,destination,notification_token FROM gateway_a2a_push WHERE task_id=? AND id>? ORDER BY id LIMIT ?`, t.id, after, n)
}
func (t sqlitePushBindings) Remove(ctx context.Context, b PushBinding) error {
	_, err := t.db.ExecContext(ctx, `DELETE FROM gateway_a2a_push WHERE task_id=? AND remote_id=?`, t.id, b.RemoteID)
	return err
}

type PushDelivery struct {
	Owner            identity.Principal
	Capability, Task string
	A2ATaskRoute
	PushBinding
}

// ResolvePushDelivery authenticates the provider's per-configuration bearer, then
// checks the task owner's current grant and endpoint before every callback.
func (s *Service) ResolvePushDelivery(ctx context.Context, bearer string) (PushDelivery, error) {
	return s.store.ResolvePushDelivery(ctx, sha256.Sum256([]byte(bearer)))
}

func (s *SQLiteStore) ResolvePushDelivery(ctx context.Context, hash [sha256.Size]byte) (PushDelivery, error) {
	var d PushDelivery
	err := s.db.QueryRowContext(ctx, `SELECT t.tenant,t.kind,t.subject,t.capability_id,t.id,b.destination,b.notification_token,t.endpoint,t.upstream_id,t.context_id
	FROM gateway_a2a_push b JOIN gateway_a2a_tasks t ON t.id=b.task_id
	JOIN gateway_capabilities c ON c.tenant=t.tenant AND c.id=t.capability_id AND c.protocol='a2a'
	JOIN gateway_upstreams u ON u.tenant=c.tenant AND u.id=c.upstream_id AND u.endpoint=t.endpoint
	JOIN gateway_grants g ON g.tenant=t.tenant AND g.kind=t.kind AND g.subject=t.subject AND g.permission=c.permission
	WHERE b.credential_hash=?`, hash[:]).Scan(&d.Owner.TenantID, &d.Owner.Kind, &d.Owner.SubjectID, &d.Capability, &d.Task, &d.Destination, &d.Token, &d.Endpoint, &d.UpstreamID, &d.ContextID)
	return d, classifyLookup(err)
}
