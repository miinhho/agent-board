package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// PushTask is a request-scoped handle for a caller authorized on the original route.
type PushTask struct {
	A2ATaskRoute
	PushBindings
}

type PushBindings interface {
	Reserve(context.Context, PushBinding, time.Time) (PushReservation, error)
	Settle(context.Context, PushReservation, PushOutcome) error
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

// A pending reservation retains its provider ID and credential until acknowledged.
// Active replays no longer need a recoverable credential.
type PushReservation struct {
	PushBinding
	Credential string
	Retry      bool
	attempt    string
}

type PushOutcome int

const (
	PushUncertain PushOutcome = iota
	PushRejected
	PushConfirmed
)

func (s *Service) ResolvePushTask(ctx context.Context, p identity.Principal, capability, id string) (PushTask, error) {
	r, err := s.ResolveA2ATask(ctx, p, capability, id)
	if err != nil {
		return PushTask{}, err
	}
	return PushTask{r, s.store.PushBindingsForTask(id)}, nil
}

func (t sqlitePushBindings) Reserve(ctx context.Context, b PushBinding, until time.Time) (PushReservation, error) {
	tx, err := t.db.BeginTx(ctx, nil)
	if err != nil {
		return PushReservation{}, err
	}
	defer func() { _ = tx.Rollback() }()
	generated := b.ID == ""
	if generated {
		err = tx.QueryRowContext(ctx, `SELECT id FROM gateway_a2a_push_pending WHERE task_id=? AND generated_id=1 AND destination=? AND notification_token=?
			UNION ALL SELECT b.id FROM gateway_a2a_push b JOIN gateway_a2a_push_generated g ON g.remote_id=b.remote_id
			WHERE b.task_id=? AND b.destination=? AND b.notification_token=?`, t.id, b.Destination, b.Token, t.id, b.Destination, b.Token).Scan(&b.ID)
		if errors.Is(err, sql.ErrNoRows) {
			b.ID = rand.Text()
		} else if err != nil {
			return PushReservation{}, err
		}
	}
	r := PushReservation{PushBinding: b}
	err = tx.QueryRowContext(ctx, `SELECT remote_id,destination,notification_token,'' FROM gateway_a2a_push WHERE task_id=? AND id=?
		UNION ALL SELECT remote_id,destination,notification_token,credential FROM gateway_a2a_push_pending WHERE task_id=? AND id=?`, t.id, b.ID, t.id, b.ID).Scan(&r.RemoteID, &r.Destination, &r.Token, &r.Credential)
	if err == nil {
		if r.Destination != b.Destination || r.Token != b.Token {
			return PushReservation{}, ErrInvalid
		}
		r.Retry = true
		if r.Credential == "" {
			return r, nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return PushReservation{}, err
	} else {
		r.RemoteID, r.Credential = rand.Text(), rand.Text()
		_, err = tx.ExecContext(ctx, `INSERT INTO gateway_a2a_push_pending(task_id,id,remote_id,credential,destination,notification_token,generated_id) VALUES(?,?,?,?,?,?,?)`, t.id, r.ID, r.RemoteID, r.Credential, r.Destination, r.Token, generated)
		if err != nil {
			return PushReservation{}, err
		}
	}
	// A crashed caller loses its claim at its outbound deadline, but its
	// provider identity survives. Late replies cannot settle a successor.
	r.attempt = rand.Text()
	err = tx.QueryRowContext(ctx, `INSERT INTO gateway_a2a_push_attempts(remote_id,owner,expires) VALUES(?,?,?)
		ON CONFLICT(remote_id) DO UPDATE SET owner=excluded.owner, expires=excluded.expires
		WHERE expires<=? RETURNING owner`, r.RemoteID, r.attempt, until.UnixMilli(), time.Now().UnixMilli()).Scan(&r.attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return PushReservation{}, ErrConflict
	}
	if err != nil {
		return PushReservation{}, err
	}
	return r, tx.Commit()
}

func (t sqlitePushBindings) Settle(ctx context.Context, r PushReservation, outcome PushOutcome) error {
	tx, err := t.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var owner string
	err = tx.QueryRowContext(ctx, `DELETE FROM gateway_a2a_push_attempts WHERE remote_id=? AND owner=? RETURNING owner`, r.RemoteID, r.attempt).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrConflict
	}
	if err != nil {
		return err
	}
	switch outcome {
	case PushUncertain:
		return tx.Commit()
	case PushConfirmed:
		hash := sha256.Sum256([]byte(r.Credential))
		_, err = tx.ExecContext(ctx, `INSERT INTO gateway_a2a_push(task_id,id,remote_id,credential_hash,destination,notification_token)
			SELECT task_id,id,remote_id,?,destination,notification_token FROM gateway_a2a_push_pending WHERE task_id=? AND remote_id=?`, hash[:], t.id, r.RemoteID)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO gateway_a2a_push_generated(remote_id) SELECT remote_id FROM gateway_a2a_push_pending WHERE remote_id=? AND generated_id=1`, r.RemoteID)
		if err != nil {
			return err
		}
	case PushRejected:
		// No provider registration exists; the caller may correct the request.
	default:
		return ErrInvalid
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM gateway_a2a_push_pending WHERE task_id=? AND remote_id=?`, t.id, r.RemoteID); err != nil {
		return err
	}
	return tx.Commit()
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
