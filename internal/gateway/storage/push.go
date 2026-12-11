package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/mysqlgen"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/postgresgen"
	"github.com/miinhho/agent-board/internal/gateway/storage/internal/sqlitegen"
)

type pushBindings struct {
	store registryReader
	task  string
}

func (s registryReader) PushBindingsForTask(task string) gateway.PushBindings {
	return pushBindings{store: s, task: task}
}

func pushBinding(id, remoteID, destination, token, authority, credential, relay string) gateway.PushBinding {
	return gateway.PushBinding{ID: id, RemoteID: remoteID, Destination: destination, Token: token, RelayURL: relay, Access: gateway.PushCredentialRef{AuthorityID: authority, CredentialID: credential}}
}

func (b pushBindings) Reserve(ctx context.Context, input gateway.PushBinding, until time.Time) (gateway.PushReservation, error) {
	if !input.ValidCredentialRef() {
		return gateway.PushReservation{}, gateway.ErrInvalid
	}
	if b.store.driver == "sqlite" {
		return b.reserveSQLite(ctx, input, until)
	}
	return b.reserveServer(ctx, input, until)
}

func validatePushReplay(saved, request gateway.PushBinding) error {
	if saved.Access != request.Access || saved.RelayURL != request.RelayURL {
		return gateway.ErrConflict
	}
	if saved.Destination != request.Destination || saved.Token != request.Token {
		return gateway.ErrInvalid
	}
	return nil
}

func (b pushBindings) reserveSQLite(ctx context.Context, input gateway.PushBinding, until time.Time) (gateway.PushReservation, error) {
	var r gateway.PushReservation
	err := inTransaction(ctx, b.store.db, nil, func(tx *sql.Tx) error {
		q := sqlitegen.New(tx)
		generated := input.ID == ""
		if generated {
			id, err := q.FindGeneratedPushID(ctx, sqlitegen.FindGeneratedPushIDParams{TaskID: b.task, Destination: input.Destination, NotificationToken: input.Token})
			switch {
			case errors.Is(err, sql.ErrNoRows):
				input.ID = rand.Text()
			case err != nil:
				return err
			default:
				input.ID = id
			}
		}
		saved, err := q.GetPushReservation(ctx, sqlitegen.GetPushReservationParams{TaskID: b.task, ID: input.ID})
		switch {
		case err == nil:
			binding := pushBinding(saved.ID, saved.RemoteID, saved.Destination, saved.NotificationToken, saved.AccessAuthority, saved.AccessCredential, saved.RelayUrl)
			if err := validatePushReplay(binding, input); err != nil {
				return err
			}
			r = gateway.PushReservation{PushBinding: binding, Credential: saved.Credential, Retry: true}
			if r.Credential == "" {
				return nil
			}
		case errors.Is(err, sql.ErrNoRows):
			r = gateway.PushReservation{PushBinding: input, Credential: rand.Text()}
			r.RemoteID = rand.Text()
			if err := q.InsertPushPending(ctx, sqlitegen.InsertPushPendingParams{TaskID: b.task, ID: r.ID, RemoteID: r.RemoteID, Credential: r.Credential, Destination: r.Destination, NotificationToken: r.Token, GeneratedID: int64(flag(generated)), AccessAuthority: r.Access.AuthorityID, AccessCredential: r.Access.CredentialID, RelayUrl: r.RelayURL}); err != nil {
				return err
			}
		default:
			return err
		}
		// The provider ID survives an expired attempt. Its successor has a new fence.
		r.Attempt, err = q.ClaimPushAttempt(ctx, sqlitegen.ClaimPushAttemptParams{RemoteID: r.RemoteID, Owner: rand.Text(), Expires: until.UnixMilli()})
		if errors.Is(err, sql.ErrNoRows) {
			return gateway.ErrConflict
		}
		return err
	})
	if err != nil {
		return gateway.PushReservation{}, err
	}
	return r, nil
}

func (b pushBindings) reserveServer(ctx context.Context, input gateway.PushBinding, until time.Time) (gateway.PushReservation, error) {
	var r gateway.PushReservation
	s := ServerStore{b.store}
	err := s.transact(ctx, func(tx *sql.Tx) error {
		var generated []byte
		if input.ID == "" {
			generated = pairHash(input.Destination, input.Token)
		}
		// Serialize first-time generated IDs even when the binding row is absent.
		var row mysqlgen.LockPushByIDRow
		var err error
		if s.driver == "mysql" {
			q := mysqlgen.New(tx)
			if _, err := q.LockPushTask(ctx, b.task); err != nil {
				return classifyLookup(err)
			}
			if generated == nil {
				row, err = q.LockPushByID(ctx, mysqlgen.LockPushByIDParams{TaskID: b.task, ID: input.ID})
			} else {
				var found mysqlgen.LockPushByGeneratedRow
				found, err = q.LockPushByGenerated(ctx, mysqlgen.LockPushByGeneratedParams{TaskID: b.task, GeneratedKey: generated})
				row = mysqlgen.LockPushByIDRow(found)
			}
		} else {
			q := postgresgen.New(tx)
			if _, err := q.LockPushTask(ctx, []byte(b.task)); err != nil {
				return classifyLookup(err)
			}
			var found postgresgen.LockPushByIDRow
			if generated == nil {
				found, err = q.LockPushByID(ctx, postgresgen.LockPushByIDParams{TaskID: []byte(b.task), ID: []byte(input.ID)})
			} else {
				var g postgresgen.LockPushByGeneratedRow
				g, err = q.LockPushByGenerated(ctx, postgresgen.LockPushByGeneratedParams{TaskID: []byte(b.task), GeneratedKey: generated})
				found = postgresgen.LockPushByIDRow(g)
			}
			row = mysqlgen.LockPushByIDRow{ID: string(found.ID), RemoteID: found.RemoteID, Destination: found.Destination, NotificationToken: found.NotificationToken, AccessAuthority: found.AccessAuthority, AccessCredential: found.AccessCredential, RelayUrl: found.RelayUrl, Credential: found.Credential, AttemptOwner: found.AttemptOwner, Expires: found.Expires}
		}
		if errors.Is(err, sql.ErrNoRows) {
			r = gateway.PushReservation{PushBinding: input, Credential: rand.Text(), Attempt: rand.Text()}
			if r.ID == "" {
				r.ID = rand.Text()
			}
			r.RemoteID = rand.Text()
			if s.driver == "mysql" {
				return mysqlgen.New(tx).InsertPushPending(ctx, mysqlgen.InsertPushPendingParams{TaskID: b.task, ID: r.ID, RemoteID: r.RemoteID, Destination: r.Destination, NotificationToken: r.Token, GeneratedKey: generated, Credential: r.Credential, AttemptOwner: present(r.Attempt), Expires: until.UnixMilli(), AccessAuthority: r.Access.AuthorityID, AccessCredential: r.Access.CredentialID, RelayUrl: r.RelayURL})
			}
			return postgresgen.New(tx).InsertPushPending(ctx, postgresgen.InsertPushPendingParams{TaskID: []byte(b.task), ID: []byte(r.ID), RemoteID: r.RemoteID, Destination: r.Destination, NotificationToken: r.Token, GeneratedKey: generated, Credential: r.Credential, AttemptOwner: present(r.Attempt), Expires: until.UnixMilli(), AccessAuthority: r.Access.AuthorityID, AccessCredential: r.Access.CredentialID, RelayUrl: r.RelayURL})
		}
		if err != nil {
			return err
		}
		binding := pushBinding(row.ID, row.RemoteID, row.Destination, row.NotificationToken, row.AccessAuthority, row.AccessCredential, row.RelayUrl)
		if err := validatePushReplay(binding, input); err != nil {
			return err
		}
		r = gateway.PushReservation{PushBinding: binding, Credential: row.Credential, Retry: true}
		if r.Credential == "" {
			return nil
		}
		if row.AttemptOwner.Valid && row.Expires > time.Now().UnixMilli() {
			return gateway.ErrConflict
		}
		r.Attempt = rand.Text()
		if s.driver == "mysql" {
			return mysqlgen.New(tx).ClaimPushAttempt(ctx, mysqlgen.ClaimPushAttemptParams{AttemptOwner: present(r.Attempt), Expires: until.UnixMilli(), TaskID: b.task, ID: r.ID})
		}
		return postgresgen.New(tx).ClaimPushAttempt(ctx, postgresgen.ClaimPushAttemptParams{AttemptOwner: present(r.Attempt), Expires: until.UnixMilli(), TaskID: []byte(b.task), ID: []byte(r.ID)})
	})
	if err != nil {
		return gateway.PushReservation{}, err
	}
	return r, nil
}

func (b pushBindings) Settle(ctx context.Context, r gateway.PushReservation, outcome gateway.PushOutcome) error {
	if b.store.driver == "sqlite" {
		return b.settleSQLite(ctx, r, outcome)
	}
	// The remote ID fences a recreated binding; the attempt fences a takeover.
	attempt := r.Attempt
	var result sql.Result
	var err error
	switch outcome {
	case gateway.PushUncertain:
		if b.store.driver == "mysql" {
			result, err = mysqlgen.New(b.store.db).ReleasePushAttempt(ctx, mysqlgen.ReleasePushAttemptParams{TaskID: b.task, RemoteID: r.RemoteID, AttemptOwner: present(attempt)})
		} else {
			result, err = postgresgen.New(b.store.db).ReleasePushAttempt(ctx, postgresgen.ReleasePushAttemptParams{TaskID: []byte(b.task), RemoteID: r.RemoteID, AttemptOwner: present(attempt)})
		}
	case gateway.PushRejected:
		if b.store.driver == "mysql" {
			result, err = mysqlgen.New(b.store.db).RejectPushAttempt(ctx, mysqlgen.RejectPushAttemptParams{TaskID: b.task, RemoteID: r.RemoteID, AttemptOwner: present(attempt)})
		} else {
			result, err = postgresgen.New(b.store.db).RejectPushAttempt(ctx, postgresgen.RejectPushAttemptParams{TaskID: []byte(b.task), RemoteID: r.RemoteID, AttemptOwner: present(attempt)})
		}
	case gateway.PushConfirmed:
		hash := sha256.Sum256([]byte(r.Credential))
		if b.store.driver == "mysql" {
			result, err = mysqlgen.New(b.store.db).ConfirmPushAttempt(ctx, mysqlgen.ConfirmPushAttemptParams{CredentialHash: hash[:], TaskID: b.task, RemoteID: r.RemoteID, AttemptOwner: present(attempt)})
		} else {
			result, err = postgresgen.New(b.store.db).ConfirmPushAttempt(ctx, postgresgen.ConfirmPushAttemptParams{CredentialHash: hash[:], TaskID: []byte(b.task), RemoteID: r.RemoteID, AttemptOwner: present(attempt)})
		}
	default:
		return gateway.ErrInvalid
	}
	return requireChange(result, err, gateway.ErrConflict)
}

func (b pushBindings) settleSQLite(ctx context.Context, r gateway.PushReservation, outcome gateway.PushOutcome) error {
	return inTransaction(ctx, b.store.db, nil, func(tx *sql.Tx) error {
		q := sqlitegen.New(tx)
		result, err := q.ReleasePushAttempt(ctx, sqlitegen.ReleasePushAttemptParams{RemoteID: r.RemoteID, Owner: r.Attempt})
		if err := requireChange(result, err, gateway.ErrConflict); err != nil {
			return err
		}
		switch outcome {
		case gateway.PushUncertain:
			return nil
		case gateway.PushConfirmed:
			hash := sha256.Sum256([]byte(r.Credential))
			if err := q.ActivatePushPending(ctx, sqlitegen.ActivatePushPendingParams{CredentialHash: hash[:], TaskID: b.task, RemoteID: r.RemoteID}); err != nil {
				return err
			}
			if err := q.TrackGeneratedPush(ctx, r.RemoteID); err != nil {
				return err
			}
		case gateway.PushRejected:
			// The provider rejected it; the caller may correct the request.
		default:
			return gateway.ErrInvalid
		}
		_, err = q.DeletePushPending(ctx, sqlitegen.DeletePushPendingParams{TaskID: b.task, RemoteID: r.RemoteID})
		return err
	})
}

func (b pushBindings) Binding(ctx context.Context, id string) (gateway.PushBinding, error) {
	switch b.store.driver {
	case "sqlite":
		r, err := sqlitegen.New(b.store.db).GetPushBinding(ctx, sqlitegen.GetPushBindingParams{TaskID: b.task, ID: id})
		return pushBinding(r.ID, r.RemoteID, r.Destination, r.NotificationToken, r.AccessAuthority, r.AccessCredential, r.RelayUrl), classifyLookup(err)
	case "mysql":
		r, err := mysqlgen.New(b.store.db).GetPushBinding(ctx, mysqlgen.GetPushBindingParams{TaskID: b.task, ID: id})
		return pushBinding(r.ID, r.RemoteID, r.Destination, r.NotificationToken, r.AccessAuthority, r.AccessCredential, r.RelayUrl), classifyLookup(err)
	default:
		r, err := postgresgen.New(b.store.db).GetPushBinding(ctx, postgresgen.GetPushBindingParams{TaskID: []byte(b.task), ID: []byte(id)})
		return pushBinding(string(r.ID), r.RemoteID, r.Destination, r.NotificationToken, r.AccessAuthority, r.AccessCredential, r.RelayUrl), classifyLookup(err)
	}
}

func (b pushBindings) Bindings(ctx context.Context, after string, n int, accessBound bool) ([]gateway.PushBinding, error) {
	switch b.store.driver {
	case "sqlite":
		rows, err := sqlitegen.New(b.store.db).ListPushBindings(ctx, sqlitegen.ListPushBindingsParams{TaskID: b.task, AfterID: after, AccessBound: int64(flag(accessBound)), PageLimit: int64(n)})
		return convertRows(rows, func(r sqlitegen.ListPushBindingsRow) gateway.PushBinding {
			return pushBinding(r.ID, r.RemoteID, r.Destination, r.NotificationToken, r.AccessAuthority, r.AccessCredential, r.RelayUrl)
		}), err
	case "mysql":
		rows, err := mysqlgen.New(b.store.db).ListPushBindings(ctx, mysqlgen.ListPushBindingsParams{TaskID: b.task, AfterID: after, AccessBound: int64(flag(accessBound)), Limit: int32(n)})
		return convertRows(rows, func(r mysqlgen.ListPushBindingsRow) gateway.PushBinding {
			return pushBinding(r.ID, r.RemoteID, r.Destination, r.NotificationToken, r.AccessAuthority, r.AccessCredential, r.RelayUrl)
		}), err
	default:
		rows, err := postgresgen.New(b.store.db).ListPushBindings(ctx, postgresgen.ListPushBindingsParams{TaskID: []byte(b.task), AfterID: []byte(after), AccessBound: accessBound, PageLimit: int32(n)})
		return convertRows(rows, func(r postgresgen.ListPushBindingsRow) gateway.PushBinding {
			return pushBinding(string(r.ID), r.RemoteID, r.Destination, r.NotificationToken, r.AccessAuthority, r.AccessCredential, r.RelayUrl)
		}), err
	}
}

func (b pushBindings) Remove(ctx context.Context, binding gateway.PushBinding) error {
	switch b.store.driver {
	case "sqlite":
		return sqlitegen.New(b.store.db).RemovePushBinding(ctx, sqlitegen.RemovePushBindingParams{TaskID: b.task, RemoteID: binding.RemoteID})
	case "mysql":
		return mysqlgen.New(b.store.db).RemovePushBinding(ctx, mysqlgen.RemovePushBindingParams{TaskID: b.task, RemoteID: binding.RemoteID})
	default:
		return postgresgen.New(b.store.db).RemovePushBinding(ctx, postgresgen.RemovePushBindingParams{TaskID: []byte(b.task), RemoteID: binding.RemoteID})
	}
}
