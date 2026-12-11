package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"
)

type serverPushBindings struct {
	store *ServerStore
	task  []byte
}

func (s *ServerStore) PushBindingsForTask(id string) PushBindings {
	return serverPushBindings{s, []byte(id)}
}

func (b serverPushBindings) Reserve(ctx context.Context, input PushBinding, until time.Time) (PushReservation, error) {
	if !validPushBindingRef(input) {
		return PushReservation{}, ErrInvalid
	}
	var r PushReservation
	err := b.store.transact(ctx, func(t serverTx) error {
		// Serialize reservations on this task, including its first generated
		// ID. An absent row cannot itself be locked on PostgreSQL.
		var found int
		if err := t.one(ctx, `SELECT 1 FROM gateway_a2a_tasks WHERE id=? FOR UPDATE`, b.task).Scan(&found); err != nil {
			return classifyLookup(err)
		}
		const existing = `SELECT ` + pushBindingFields + `,credential,attempt_owner,expires FROM gateway_a2a_push WHERE task_id=? AND `
		q := existing + `id=? FOR UPDATE`
		key := []byte(input.ID)
		var generatedKey []byte
		if input.ID == "" {
			generatedKey = pairHash(input.Destination, input.Token)
			q, key = existing+`generated_key=? FOR UPDATE`, generatedKey
		}
		var owner sql.NullString
		var expires int64
		err := t.one(ctx, q, b.task, key).Scan(&r.ID, &r.RemoteID, &r.Destination, &r.Token, &r.Access.AuthorityID, &r.Access.CredentialID, &r.RelayURL, &r.Credential, &owner, &expires)
		if errors.Is(err, sql.ErrNoRows) {
			r.PushBinding = input
			if r.ID == "" {
				r.ID = rand.Text()
			}
			r.RemoteID, r.Credential, r.attempt = rand.Text(), rand.Text(), rand.Text()
			return t.exec(ctx, `INSERT INTO gateway_a2a_push(task_id,id,remote_id,destination,notification_token,generated_key,credential,attempt_owner,expires,access_authority,access_credential,relay_url)
VALUES(?,?,?,?,?,?,?,?,?,NULLIF(?,''),NULLIF(?,''),NULLIF(?,''))`, b.task, []byte(r.ID), r.RemoteID, r.Destination, r.Token, generatedKey, r.Credential, r.attempt, until.UnixMilli(), input.Access.AuthorityID, input.Access.CredentialID, input.RelayURL)
		}
		if err != nil {
			return err
		}
		if r.Access != input.Access || r.RelayURL != input.RelayURL {
			return ErrConflict
		}
		if r.Destination != input.Destination || r.Token != input.Token {
			return ErrInvalid
		}
		r.Retry = true
		if r.Credential == "" {
			return nil
		} // confirmed replay, never contact the provider
		if owner.Valid && expires > time.Now().UnixMilli() {
			return ErrConflict
		}
		r.attempt = rand.Text()
		return t.exec(ctx, `UPDATE gateway_a2a_push SET attempt_owner=?,expires=? WHERE task_id=? AND id=?`, r.attempt, until.UnixMilli(), b.task, []byte(r.ID))
	})
	if err != nil {
		return PushReservation{}, err
	}
	return r, nil
}

func (b serverPushBindings) Settle(ctx context.Context, r PushReservation, outcome PushOutcome) error {
	// The remote ID fences a deleted/recreated configuration. The attempt
	// fences a delayed reply after another caller has taken over that ID.
	const owned = ` WHERE task_id=? AND remote_id=? AND attempt_owner=?`
	var q string
	var args []any
	switch outcome {
	case PushUncertain:
		q = `UPDATE gateway_a2a_push SET attempt_owner=NULL,expires=0` + owned
	case PushRejected:
		q = `DELETE FROM gateway_a2a_push` + owned
	case PushConfirmed:
		hash := sha256.Sum256([]byte(r.Credential))
		q = `UPDATE gateway_a2a_push SET credential='',credential_hash=?,attempt_owner=NULL,expires=0` + owned
		args = append(args, hash[:])
	default:
		return ErrInvalid
	}
	res, err := b.store.db.ExecContext(ctx, b.store.bind(q), append(args, b.task, r.RemoteID, r.attempt)...)
	return requireChange(res, err, ErrConflict)
}

const confirmedBindings = `SELECT ` + pushBindingFields + ` FROM gateway_a2a_push WHERE credential_hash IS NOT NULL AND task_id=?`

func (b serverPushBindings) Binding(ctx context.Context, id string) (PushBinding, error) {
	var out PushBinding
	err := b.store.row(ctx, confirmedBindings+` AND id=?`, b.task, []byte(id)).Scan(&out.ID, &out.RemoteID, &out.Destination, &out.Token, &out.Access.AuthorityID, &out.Access.CredentialID, &out.RelayURL)
	return out, classifyLookup(err)
}
func (b serverPushBindings) Bindings(ctx context.Context, after string, n int, accessBound bool) ([]PushBinding, error) {
	return queryMany(ctx, b.store.query, func(rows *sql.Rows, out *PushBinding) error {
		return rows.Scan(&out.ID, &out.RemoteID, &out.Destination, &out.Token, &out.Access.AuthorityID, &out.Access.CredentialID, &out.RelayURL)
	}, confirmedBindings+` AND id>?`+pushBindingScope(accessBound)+` ORDER BY id LIMIT ?`, b.task, []byte(after), n)
}
func (b serverPushBindings) Remove(ctx context.Context, p PushBinding) error {
	_, err := b.store.db.ExecContext(ctx, b.store.bind(`DELETE FROM gateway_a2a_push WHERE task_id=? AND remote_id=? AND credential_hash IS NOT NULL`), b.task, p.RemoteID)
	return err
}
